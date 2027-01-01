# -*- coding: utf-8 -*-
"""
NOVEL STUDIO BACKEND SERVER (aiohttp.web)
Máy chủ API nội bộ cung cấp dịch vụ cho Giao diện Đồ họa Novel Studio (LinguaGacha style).
Hỗ trợ SSE (Server-Sent Events) đẩy tiến độ thời gian thực, log console, và điều phối tác vụ.
"""
import sys
import os
from pathlib import Path

# Redirect stdout/stderr to log file if running under pythonw or windowless
log_dir = Path(__file__).resolve().parent.parent.parent / "logs"
log_dir.mkdir(parents=True, exist_ok=True)
server_log_file = open(log_dir / "studio_server.log", "a", encoding="utf-8", buffering=1)

if sys.stdout is None:
    sys.stdout = server_log_file
else:
    try:
        sys.stdout.reconfigure(encoding='utf-8', errors='replace')
    except Exception:
        pass

if sys.stderr is None:
    sys.stderr = server_log_file
else:
    try:
        sys.stderr.reconfigure(encoding='utf-8', errors='replace')
    except Exception:
        pass

import re
import json
import time
import shutil
import asyncio
import subprocess
import webbrowser
from datetime import datetime
from pathlib import Path
from typing import Dict, Any, List, Optional, Set

from aiohttp import web

# Add workspace to sys.path
WORKSPACE_DIR = Path(__file__).resolve().parent.parent.parent.parent
if str(WORKSPACE_DIR) not in sys.path:
    sys.path.insert(0, str(WORKSPACE_DIR))

from tools.src.core.paths import PROJECTS_DIR, WEB_DIR, TOOLS_DIR
from tools.src.core.safe_io import atomic_write_text, parse_complete_json_object
from tools.src.core.raw_bracket_checker import (
    sync_and_get_raw_alerts,
    dismiss_raw_alert,
    restore_dismissed_raw_alerts,
    get_raw_alert_context,
)
from tools.src.core.config import load_config, save_config, fetch_llmgate_models, fetch_llmgate_models_with_pricing, is_text_generation_model
from tools.src.core.novel_context import NovelContext, discover_novels
from tools.src.core.ai_client import AIClient
from tools.src.services.syosetu_scraper import SyosetuNovel, extract_novel_code, clean_filename
from tools.src.services.unified_scraper import get_novel_scraper
from tools.src.services.translator import translate_chapter, _glossary_write_lock
from tools.src.services.glossary_miner import auto_sync_glossary_from_translated
from tools.src.services.reorganize_glossary import normalize_events_md
from tools.src.services.snapshot_history import (
    SnapshotHistory,
    append_glossary_changelog,
    read_glossary_changelog,
    summarize_glossary_snapshots,
)
from tools.src.services.web_builder import build_web_chapters
from tools.src.services.chapter_summarizer import (
    SUMMARY_STYLE_PRESETS,
    load_standalone_summaries,
    upsert_summary_items,
    delete_standalone_summary,
    collect_chapters_for_range,
    split_chapters_into_batches,
    build_summary_prompts,
    get_default_summarizer_system_prompt,
    is_japanese_drift,
    load_summarizer_styles,
    load_summarizer_system_prompt,
    parse_batch_summary_output,
    save_summarizer_system_prompt,
    export_summaries_markdown,
    now_str as _summary_now_str,
)
from tools.src.services.canon_audit import audit_novel_chapters

class StudioState:
    def __init__(self):
        self.novels: List[NovelContext] = discover_novels()
        self.active_novel: Optional[NovelContext] = self.novels[0] if self.novels else None
        self.cfg: Dict[str, Any] = load_config()
        self.ai: AIClient = AIClient(self.cfg, log_cb=self.log, stream_cb=self.on_stream_progress)
        self.sse_queues: Set[asyncio.Queue] = set()
        self.current_task: Optional[asyncio.Task] = None
        self.is_task_running: bool = False
        self.task_info: Dict[str, Any] = {"name": "", "progress": 0, "total": 0, "status": "idle"}

    def refresh_novels(self):
        self.novels = discover_novels()
        if self.novels:
            if not self.active_novel or not any(n.name == self.active_novel.name for n in self.novels):
                self.active_novel = self.novels[0]

    async def broadcast(self, event_type: str, data: Any):
        payload = json.dumps({"event": event_type, "data": data, "timestamp": time.time()}, ensure_ascii=False)
        dead = []
        for q in list(self.sse_queues):
            try:
                await q.put(payload)
            except Exception:
                dead.append(q)
        for d in dead:
            self.sse_queues.discard(d)

    async def log(self, message: str, level: str = "info"):
        print(f"[{level.upper()}] {message}")
        await self.broadcast("log", {"message": message, "level": level})

    async def on_stream_progress(self, model: str, content_chars: int, reasoning_chars: int):
        if self.is_task_running:
            await self.broadcast("stream_progress", {
                "model": model,
                "content_chars": content_chars,
                "reasoning_chars": reasoning_chars,
            })

state = StudioState()

# ----------------- SSE STREAM -----------------
async def sse_handler(request: web.Request) -> web.StreamResponse:
    response = web.StreamResponse(
        status=200,
        reason='OK',
        headers={
            'Content-Type': 'text/event-stream',
            'Cache-Control': 'no-cache',
            'Connection': 'keep-alive',
        }
    )
    await response.prepare(request)
    q: asyncio.Queue = asyncio.Queue()
    state.sse_queues.add(q)
    try:
        # Send initial status
        init_data = json.dumps({"event": "status", "data": state.task_info}, ensure_ascii=False)
        await response.write(f"data: {init_data}\n\n".encode('utf-8'))

        while True:
            data = await q.get()
            await response.write(f"data: {data}\n\n".encode('utf-8'))
    except (asyncio.CancelledError, ConnectionResetError, Exception):
        pass
    finally:
        state.sse_queues.discard(q)
    return response

# ----------------- NOVEL MANAGEMENT API -----------------
async def get_novels(request: web.Request) -> web.Response:
    state.refresh_novels()
    res = []
    for n in state.novels:
        raws = n.list_raw_chapters()
        trans = n.list_translated_chapters()
        res.append({
            "name": n.name,
            "title": n.get_display_title(),
            "raw_count": len(raws),
            "translated_count": len(trans),
            "has_characters": (n.glossary_dir / "characters.md").exists(),
            "has_terms": (n.glossary_dir / "terms.md").exists(),
            "is_active": (state.active_novel and state.active_novel.name == n.name)
        })
    return web.json_response({"novels": res, "active": state.active_novel.name if state.active_novel else None})

async def select_novel(request: web.Request) -> web.Response:
    if state.is_task_running:
        return web.json_response({"success": False, "error": "Đang có tác vụ ngầm đang chạy, vui lòng dừng trước khi đổi truyện"}, status=400)
    data = await request.json()
    name = data.get("name")
    for n in state.novels:
        if n.name == name:
            state.active_novel = n
            await state.log(f"Đã chuyển sang bộ truyện: {name}", "info")
            await state.broadcast("novel_changed", {"name": name})
            return web.json_response({"success": True, "active": name})
    return web.json_response({"success": False, "error": "Không tìm thấy truyện"}, status=404)

def _scaffold_new_novel_dir(
    target_dir: Path,
    clean_name: str,
    title: str,
    author: str = "Chưa rõ",
    syosetu_code: str = "",
    description: str = "",
    tags: str = "",
) -> None:
    """Khởi tạo đầy đủ cây thư mục và bộ file Glossary chuẩn sạch (0 mục) cho 1 bộ truyện mới."""
    target_dir.mkdir(parents=True, exist_ok=True)
    (target_dir / "raw").mkdir(parents=True, exist_ok=True)
    (target_dir / "translated").mkdir(parents=True, exist_ok=True)
    (target_dir / "images").mkdir(parents=True, exist_ok=True)
    (target_dir / "glossary").mkdir(parents=True, exist_ok=True)
    (target_dir / "backups" / "truoc_bien_tap").mkdir(parents=True, exist_ok=True)
    (target_dir / "backups" / "truoc_chuan_hoa").mkdir(parents=True, exist_ok=True)
    (target_dir / "backups" / "glossary").mkdir(parents=True, exist_ok=True)

    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    readme_content = f"""# 📖 {title}
- **Tên thư mục dự án:** `{clean_name}`
- **Tác giả:** {author}
- **Thể loại:** {tags or 'Chưa phân loại'}
- **Nguồn raw Syosetu:** {f'https://ncode.syosetu.com/{syosetu_code}/' if syosetu_code else 'Nguồn thủ công'}
- **Mô tả:** {description or 'Dự án dịch Light Novel chất lượng cao qua NovelStudio AI Suite.'}
- **Ngày khởi tạo:** `{now_str}`
"""
    (target_dir / "README.md").write_text(readme_content, encoding="utf-8")
    (target_dir / "glossary" / "characters.md").write_text(
        f"# 👥 DANH SÁCH NHÂN VẬT & MA TRẬN XƯNG HÔ\n*Bộ truyện: {title}*\n", encoding="utf-8"
    )
    (target_dir / "glossary" / "terms.md").write_text(
        f"# 📖 TỪ ĐIỂN THUẬT NGỮ & CANON DATABASE\n*Bộ truyện: {title}*\n", encoding="utf-8"
    )
    (target_dir / "glossary" / "factions_orgs.md").write_text(
        f"# 🏰 PHE PHÁI & TỔ CHỨC (FACTIONS & ORGS)\n*Bộ truyện: {title}*\n", encoding="utf-8"
    )
    (target_dir / "glossary" / "events.md").write_text(
        f"# 🗓️ DÒNG THỜI GIAN SỰ KIỆN (EVENTS)\n*Bộ truyện: {title}*\n", encoding="utf-8"
    )
    (target_dir / "glossary" / "pronouns.md").write_text(
        f"# 💬 MA TRẬN XƯNG HÔ CÓ HƯỚNG\n*Bộ truyện: {title}*\n", encoding="utf-8"
    )
    (target_dir / "glossary" / "ENTITY_INDEX.md").write_text(
        f"# 📑 MỤC LỤC THỰC THỂ TOÀN BỘ (ENTITY INDEX)\n*Bộ truyện: {title}*\n*Tự động đồng bộ và nạp vào Context Cache*\n",
        encoding="utf-8",
    )
    (target_dir / "style_guide.md").write_text(
        f"# 🎨 QUY CHUẨN PHONG CÁCH RIÊNG ({title})\n*Kế thừa toàn bộ từ Master Style Guide toàn cục*\n- Giọng điệu chủ đạo: Sắc bén, dứt khoát chuẩn Light Novel.\n- Đại từ xưng hô đặc thù:\n",
        encoding="utf-8",
    )
    (target_dir / "CHANGELOG.md").write_text(
        f"# 📜 NHẬT KÝ THAY ĐỔI & BIÊN TẬP DỰ ÁN\n\n| Thời gian | Danh mục | Nội dung chi tiết |\n| :--- | :--- | :--- |\n| `{now_str}` | **Khởi tạo** | Khởi tạo dự án truyện `{clean_name}` ({title}) qua NovelStudio UI |\n",
        encoding="utf-8",
    )


async def create_novel(request: web.Request) -> web.Response:
    try:
        data = await request.json()
        raw_name = data.get("name", "").strip()
        title = data.get("title", "").strip()
        author = re.sub(r'^作者\s*[：:]\s*', '', data.get("author", "").strip()).strip() or "Chưa rõ"
        syosetu_code = extract_novel_code(data.get("syosetu_code", "").strip())
        description = data.get("description", "").strip()
        tags = data.get("tags", "").strip()

        # Intelligent fallback for project folder name
        if not raw_name:
            if syosetu_code:
                raw_name = syosetu_code
            elif title:
                raw_name = make_folder_slug(title, fallback="")
            else:
                raw_name = f"Novel_{datetime.now().strftime('%Y%m%d_%H%M%S')}"

        if not title:
            title = syosetu_code or raw_name

        # Sanitize folder name for Windows (keep Vietnamese NFC accents and spaces)
        import unicodedata
        clean_name = unicodedata.normalize("NFC", raw_name)
        clean_name = re.sub(r'[\\/:*?"<>|\x00-\x1f]+', ' ', clean_name)
        clean_name = re.sub(r'\s+', ' ', clean_name).strip(' .')
        if not clean_name:
            clean_name = syosetu_code or f"Novel_{datetime.now().strftime('%Y%m%d_%H%M%S')}"

        target_dir = PROJECTS_DIR / clean_name

        # If syosetu_code provided, try to fetch info from Syosetu first
        if syosetu_code:
            try:
                import httpx
                syosetu = SyosetuNovel(syosetu_code)
                async with httpx.AsyncClient(timeout=10.0) as client:
                    ok = await syosetu.fetch_novel_info_and_toc(client)
                    if ok:
                        if not title or title == raw_name or title == syosetu_code:
                            title = syosetu.title or title
                        if not author or author == "Chưa rõ":
                            author = syosetu.author or author
            except Exception:
                pass

        if target_dir.exists():
            # Already exists: refresh and activate instead of throwing error
            state.refresh_novels()
            for n in state.novels:
                if n.name == clean_name:
                    state.active_novel = n
                    break
            await state.log(f"📁 Thư mục dự án '{clean_name}' đã có sẵn, đã tự động kích hoạt bộ truyện này!", "info")
            await state.broadcast("novel_changed", {"name": clean_name})
            return web.json_response({
                "success": True,
                "novel": clean_name,
                "title": title,
                "folder": str(target_dir),
                "raw_dir": str(target_dir / "raw"),
                "already_existed": True,
                "syosetu_code": syosetu_code
            })

        # Create standard directory tree & clean glossary files
        try:
            _scaffold_new_novel_dir(
                target_dir,
                clean_name=clean_name,
                title=title,
                author=author,
                syosetu_code=syosetu_code,
                description=description,
                tags=tags,
            )
        except OSError as e:
            return web.json_response({
                "success": False,
                "error": f"Không thể tạo thư mục dự án (tên thư mục/đường dẫn quá dài hoặc bị Windows từ chối khi chưa bật Long Paths). Vui lòng rút gọn tên thư mục rồi thử lại. Chi tiết: {e}"
            }, status=400)

        # Refresh state and activate the newly created novel
        state.refresh_novels()
        for n in state.novels:
            if n.name == clean_name:
                state.active_novel = n
                break

        await state.log(f"🎉 Đã khởi tạo thành công bộ truyện mới: {title} ({clean_name})!", "success")
        await state.broadcast("novel_changed", {"name": clean_name})

        return web.json_response({
            "success": True,
            "novel": clean_name,
            "title": title,
            "folder": str(target_dir),
            "syosetu_code": syosetu_code
        })
    except Exception as e:
        return web.json_response({"success": False, "error": str(e)}, status=500)

async def rename_novel(request: web.Request) -> web.Response:
    try:
        data = await request.json()
        old_name = data.get("old_name", "").strip()
        new_name = data.get("new_name", "").strip()

        if not old_name:
            return web.json_response({"success": False, "error": "Tên thư mục cũ không được để trống"}, status=400)
        if not new_name:
            return web.json_response({"success": False, "error": "Tên thư mục mới không được để trống"}, status=400)

        # Sanitize new_name for Windows filesystem (keep Vietnamese NFC accents and spaces)
        import unicodedata
        clean_new_name = unicodedata.normalize("NFC", new_name)
        clean_new_name = re.sub(r'[\\/:*?"<>|\x00-\x1f]+', ' ', clean_new_name)
        clean_new_name = re.sub(r'\s+', ' ', clean_new_name).strip(' .')
        if not clean_new_name:
            return web.json_response({"success": False, "error": "Tên thư mục mới chứa ký tự không hợp lệ"}, status=400)

        old_dir = PROJECTS_DIR / old_name
        # Path traversal guard
        try:
            old_dir.resolve().relative_to(PROJECTS_DIR.resolve())
        except ValueError:
            return web.json_response({"success": False, "error": "Đường dẫn không hợp lệ"}, status=403)

        if not old_dir.exists() or not old_dir.is_dir():
            return web.json_response({"success": False, "error": f"Không tìm thấy thư mục dự án '{old_name}'"}, status=404)

        if clean_new_name == old_name:
            return web.json_response({"success": True, "old_name": old_name, "new_name": old_name, "message": "Tên không đổi"})

        new_dir = PROJECTS_DIR / clean_new_name
        try:
            new_dir.resolve().relative_to(PROJECTS_DIR.resolve())
        except ValueError:
            return web.json_response({"success": False, "error": "Tên mới không hợp lệ"}, status=403)

        if new_dir.exists() and new_dir.resolve() != old_dir.resolve():
            return web.json_response({"success": False, "error": f"Thư mục '{clean_new_name}' đã tồn tại sẵn trong projects/!"}, status=400)

        if state.is_task_running and state.active_novel and state.active_novel.name == old_name:
            return web.json_response({"success": False, "error": "Dự án đang chạy tác vụ ngầm, vui lòng dừng tác vụ trước khi đổi tên!"}, status=400)

        # Rename the directory
        try:
            shutil.move(str(old_dir), str(new_dir))
        except PermissionError:
            return web.json_response({
                "success": False,
                "error": f"Không thể đổi tên vì thư mục '{old_name}' đang được mở trong ứng dụng khác (Explorer, CMD, VS Code). Vui lòng đóng cửa sổ đó lại và thử lại."
            }, status=409)

        # Update README.md if present
        readme_file = new_dir / "README.md"
        if readme_file.exists():
            try:
                content = readme_file.read_text(encoding="utf-8")
                new_content = content.replace(f"- **Tên thư mục dự án:** `{old_name}`", f"- **Tên thư mục dự án:** `{clean_new_name}`")
                readme_file.write_text(new_content, encoding="utf-8")
            except Exception:
                pass

        was_active = (state.active_novel and state.active_novel.name == old_name)
        state.refresh_novels()
        if was_active:
            for n in state.novels:
                if n.name == clean_new_name:
                    state.active_novel = n
                    break

        await state.log(f"✏️ Đã đổi tên dự án từ '{old_name}' thành '{clean_new_name}' thành công!", "success")
        await state.broadcast("novel_changed", {"name": state.active_novel.name if state.active_novel else clean_new_name})
        await state.broadcast("raw_files_updated", {})

        return web.json_response({
            "success": True,
            "old_name": old_name,
            "new_name": clean_new_name,
            "active": state.active_novel.name if state.active_novel else None
        })
    except Exception as e:
        return web.json_response({"success": False, "error": str(e)}, status=500)

async def delete_novel(request: web.Request) -> web.Response:
    try:
        data = await request.json()
        name = data.get("name", "").strip()
        confirm = data.get("confirm", False)

        if not name:
            return web.json_response({"success": False, "error": "Tên thư mục không được để trống"}, status=400)
        if not confirm:
            return web.json_response({"success": False, "error": "Cần xác nhận trước khi xóa dự án"}, status=400)

        target_dir = PROJECTS_DIR / name
        try:
            target_dir.resolve().relative_to(PROJECTS_DIR.resolve())
        except ValueError:
            return web.json_response({"success": False, "error": "Đường dẫn không hợp lệ"}, status=403)

        if not target_dir.exists() or not target_dir.is_dir():
            return web.json_response({"success": False, "error": f"Không tìm thấy thư mục dự án '{name}'"}, status=404)

        if state.is_task_running and state.active_novel and state.active_novel.name == name:
            return web.json_response({"success": False, "error": "Dự án đang chạy tác vụ ngầm, vui lòng dừng tác vụ trước khi xóa!"}, status=400)

        try:
            shutil.rmtree(target_dir)
        except PermissionError:
            return web.json_response({
                "success": False,
                "error": f"Không thể xóa vì file/thư mục trong '{name}' đang được mở trong ứng dụng khác. Vui lòng đóng các cửa sổ đang mở rồi thử lại."
            }, status=409)

        was_active = (state.active_novel and state.active_novel.name == name)
        state.refresh_novels()
        if was_active:
            state.active_novel = state.novels[0] if state.novels else None

        await state.log(f"🗑️ Đã xóa vĩnh viễn dự án '{name}' khỏi hệ thống.", "warn")
        await state.broadcast("novel_changed", {"name": state.active_novel.name if state.active_novel else None, "deleted": name})
        await state.broadcast("raw_files_updated", {})

        return web.json_response({
            "success": True,
            "deleted": name,
            "active": state.active_novel.name if state.active_novel else None
        })
    except Exception as e:
        return web.json_response({"success": False, "error": str(e)}, status=500)

async def get_novel_info(request: web.Request) -> web.Response:
    if not state.active_novel:
        return web.json_response({"error": "Chưa chọn bộ truyện"}, status=400)

    n = state.active_novel
    raws = n.list_raw_chapters()
    trans = n.list_translated_chapters()

    raw_nums = set(ep for ep, _ in raws)
    trans_nums = set(ep for ep, _ in trans)
    untranslated = sorted(list(raw_nums - trans_nums))

    return web.json_response({
        "name": n.name,
        "title": n.get_display_title(),
        "folder": str(n.folder),
        "raw_dir": str(n.raw_dir),
        "translated_dir": str(n.translated_dir),
        "raw_count": len(raws),
        "translated_count": len(trans),
        "raw_min": raws[0][0] if raws else 0,
        "raw_max": raws[-1][0] if raws else 0,
        "trans_min": trans[0][0] if trans else 0,
        "trans_max": trans[-1][0] if trans else 0,
        "untranslated_count": len(untranslated),
        "untranslated_episodes": untranslated[:50]
    })

async def get_novel_raw_files(request: web.Request) -> web.Response:
    novel_name = request.query.get("novel", "").strip()
    target_novel = None
    if novel_name:
        for n in state.novels:
            if n.name == novel_name:
                target_novel = n
                break
    if not target_novel:
        target_novel = state.active_novel

    if not target_novel:
        return web.json_response({"success": False, "error": "Chưa chọn bộ truyện"}, status=400)

    raw_files = []
    if target_novel.raw_dir.exists():
        trans_dict = {ep: p.name for ep, p in target_novel.list_translated_chapters()}
        files = list(target_novel.raw_dir.glob("*.txt"))
        def get_ep_num(f):
            m = re.search(r"chuong_(\d+)", f.name)
            return int(m.group(1)) if m else 999999
        files = sorted(files, key=get_ep_num)

        for f in files:
            m = re.search(r"chuong_(\d+)", f.name)
            ep = int(m.group(1)) if m else None
            is_translated = (ep in trans_dict) if ep is not None else False
            stat = f.stat()
            size_kb = round(stat.st_size / 1024, 1)
            raw_files.append({
                "filename": f.name,
                "ep": ep,
                "is_translated": is_translated,
                "translated_file": trans_dict.get(ep, ""),
                "size_bytes": stat.st_size,
                "size_str": f"{size_kb} KB" if size_kb > 0 else f"{stat.st_size} B",
                "modified": datetime.fromtimestamp(stat.st_mtime).strftime("%Y-%m-%d %H:%M:%S"),
                "full_path": str(f)
            })

    return web.json_response({
        "success": True,
        "novel": target_novel.name,
        "raw_dir": str(target_novel.raw_dir),
        "total": len(raw_files),
        "files": raw_files
    })

async def read_file_preview(request: web.Request) -> web.Response:
    file_path = request.query.get("path", "").strip()
    if not file_path:
        return web.json_response({"success": False, "error": "Đường dẫn file trống"}, status=400)

    p = Path(file_path)
    try:
        p = p.resolve()
        try:
            p.relative_to(WORKSPACE_DIR.resolve())
        except ValueError:
            return web.json_response({"success": False, "error": "Đường dẫn ngoài thư mục dự án"}, status=403)
        if not p.exists() or not p.is_file():
            return web.json_response({"success": False, "error": "File không tồn tại"}, status=404)

        content = p.read_text(encoding="utf-8", errors="replace")
        return web.json_response({
            "success": True,
            "filename": p.name,
            "path": str(p),
            "size": len(content),
            "content": content[:60000]
        })
    except Exception as e:
        return web.json_response({"success": False, "error": str(e)}, status=500)

# ----------------- CONFIG API -----------------
async def get_config(request: web.Request) -> web.Response:
    state.cfg = load_config()
    safe_cfg = json.loads(json.dumps(state.cfg))
    return web.json_response(safe_cfg)

async def update_config(request: web.Request) -> web.Response:
    data = await request.json()
    cur_cfg = load_config()
    for k, v in data.items():
        if isinstance(v, dict) and k in cur_cfg and isinstance(cur_cfg[k], dict):
            cur_cfg[k].update(v)
        else:
            cur_cfg[k] = v
    save_config(cur_cfg)
    state.cfg = load_config()
    state.ai = AIClient(state.cfg, log_cb=state.log, stream_cb=state.on_stream_progress)
    if not set(data.keys()).issubset({"ui_theme"}):
        await state.log(f"Đã cập nhật cấu hình AI thành công ({state.ai.provider} - {state.ai.model})!", "success")
    return web.json_response({"success": True, "config": state.cfg})

async def test_config(request: web.Request) -> web.Response:
    try:
        data = {}
        if request.can_read_body:
            try:
                data = await request.json()
            except Exception:
                data = {}

        if data and "provider" in data:
            test_provider = data["provider"]
            test_cfg = load_config()
            test_cfg["active_provider"] = test_provider
            if test_provider == "gemini_free":
                if "api_key" in data and data["api_key"]:
                    test_cfg["gemini_free"]["api_key"] = data["api_key"]
                if "model" in data and data["model"]:
                    test_cfg["gemini_free"]["model"] = data["model"]
            elif test_provider == "llmgate":
                if "api_key" in data and data["api_key"]:
                    test_cfg["llmgate"]["api_key"] = data["api_key"]
                if "base_url" in data and data["base_url"]:
                    test_cfg["llmgate"]["base_url"] = data["base_url"]
                if "model" in data and data["model"]:
                    test_cfg["llmgate"]["model"] = data["model"]
            client = AIClient(test_cfg, log_cb=state.log)
        else:
            client = state.ai

        provider = client.provider
        model = client.model
        t0 = time.time()
        res = await client.generate(
            system_instruction="Bạn là trợ lý kiểm tra kết nối AI của NovelStudio.",
            user_prompt="Xin chào! Hãy phản hồi đúng một từ duy nhất: 'OK'."
        )
        elapsed = time.time() - t0
        return web.json_response({
            "success": True,
            "provider": provider,
            "model": model,
            "response": res.strip(),
            "elapsed_seconds": round(elapsed, 2)
        })
    except Exception as e:
        return web.json_response({"success": False, "error": str(e)}, status=500)

async def get_llmgate_models(request: web.Request) -> web.Response:
    try:
        cfg = load_config()
        api_key = request.query.get("api_key", "").strip() or cfg.get("llmgate", {}).get("api_key", "")
        base_url = request.query.get("base_url", "").strip() or cfg.get("llmgate", {}).get("base_url", "https://llmgate.app/v1")
        if not api_key:
            return web.json_response({"success": False, "error": "Chưa có LLMGate API Key"}, status=400)
        res = await fetch_llmgate_models_with_pricing(api_key, base_url)
        return web.json_response({
            "success": True,
            "models": res["models"],
            "pricing": res["pricing"],
            "conversion": res["conversion"],
        })
    except Exception as e:
        return web.json_response({"success": False, "error": str(e)}, status=500)

async def get_gemini_models(request: web.Request) -> web.Response:
    try:
        cfg = load_config()
        api_key = request.query.get("api_key", "").strip() or cfg.get("gemini_free", {}).get("api_key", "")
        if not api_key:
            return web.json_response({"success": False, "error": "Chưa có Gemini API Key"}, status=400)
        from tools.src.core.config import fetch_gemini_models
        models = await fetch_gemini_models(api_key)
        return web.json_response({"success": True, "models": models})
    except Exception as e:
        return web.json_response({"success": False, "error": str(e)}, status=500)

def make_folder_slug(title_or_vi: str, fallback: str = "") -> str:
    """Tạo tên thư mục dự án chuẩn NFC: giữ nguyên toàn bộ độ dài, chỉ lọc 9 ký tự cấm Windows, gộp khoảng trắng và cắt dấu chấm/cách ở 2 đầu."""
    import unicodedata
    text = unicodedata.normalize("NFC", str(title_or_vi or ""))
    cleaned = re.sub(r'[\\/:*?"<>|\x00-\x1f]+', ' ', text)
    cleaned = re.sub(r'\s+', ' ', cleaned).strip(' .')
    return cleaned or fallback


def _translate_title_free(raw_title: str) -> tuple:
    """Dịch tiêu đề qua 2 tầng miễn phí bằng urllib: Tầng 1 MyMemory, Tầng 2 Google GTX."""
    import urllib.parse
    import urllib.request

    text = (raw_title or "").strip()
    if not text:
        return "", "none"

    # Tier 1: MyMemory Free API
    try:
        mm_url = f"https://api.mymemory.translated.net/get?q={urllib.parse.quote(text)}&langpair=ja|vi"
        req = urllib.request.Request(mm_url, headers={"User-Agent": "NovelStudio/1.0"})
        with urllib.request.urlopen(req, timeout=12) as resp:
            mm_data = json.loads(resp.read().decode("utf-8"))
        status_code = int(mm_data.get("responseStatus") or 0)
        translated = (mm_data.get("responseData") or {}).get("translatedText", "").strip()
        if status_code == 200 and translated and not translated.upper().startswith("MYMEMORY WARNING"):
            return translated, "mymemory"
    except Exception:
        pass

    # Tier 2: Google GTX fallback
    gg_url = f"https://translate.googleapis.com/translate_a/single?client=gtx&sl=ja&tl=vi&dt=t&q={urllib.parse.quote(text)}"
    req = urllib.request.Request(gg_url, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=12) as resp:
        gg_data = json.loads(resp.read().decode("utf-8"))
    gg_text = "".join(seg[0] for seg in (gg_data[0] or []) if seg and seg[0]).strip()
    if not gg_text:
        raise RuntimeError("Không nhận được bản dịch từ MyMemory hoặc Google GTX")
    return gg_text, "gtx"


async def translate_title_handler(request: web.Request) -> web.Response:
    """POST /api/translate-title: Lấy nguyên văn tiêu đề Syosetu (nếu truyền url) và dịch miễn phí 2 tầng."""
    try:
        data = await request.json()
        url_or_code = (data.get("url") or data.get("query") or "").strip()
        raw_title = (data.get("raw_title") or "").strip()
        code = ""

        if url_or_code:
            _, code, scraper = get_novel_scraper(url_or_code)
            if not raw_title and code:
                import httpx
                async with httpx.AsyncClient(timeout=15.0, follow_redirects=True) as client:
                    ok = await scraper.fetch_novel_info_and_toc(client)
                    if ok and scraper.title:
                        raw_title = scraper.title.strip()

        if not raw_title:
            return web.json_response({"success": False, "error": "Thiếu URL Syosetu hoặc tiêu đề gốc để dịch"}, status=400)

        vi_title, source = await asyncio.to_thread(_translate_title_free, raw_title)
        folder_slug = make_folder_slug(vi_title, fallback=code or "")
        return web.json_response({
            "success": True,
            "raw_title": raw_title,
            "vi_title": vi_title,
            "folder_slug": folder_slug,
            "source": source,
        })
    except Exception as e:
        return web.json_response({"success": False, "error": f"Lỗi dịch tên truyện: {str(e)}"}, status=500)


# ----------------- UNIFIED SCRAPER API (SYOSETU & KAKUYOMU) -----------------
async def syosetu_info(request: web.Request) -> web.Response:
    url_or_code = request.query.get("query", "").strip()
    if not url_or_code:
        return web.json_response({"success": False, "error": "Vui lòng nhập URL hoặc mã truyện (Syosetu / Kakuyomu)"}, status=400)

    try:
        source_type, code, scraper = get_novel_scraper(url_or_code)
        if not code:
            return web.json_response({"success": False, "error": "Mã truyện hoặc URL không hợp lệ."}, status=400)

        import httpx
        async with httpx.AsyncClient(timeout=15.0, follow_redirects=True) as client:
            ok = await scraper.fetch_novel_info_and_toc(client)
            if not ok:
                return web.json_response({"success": False, "error": f"Không tìm thấy truyện trên {source_type.title()} (Lỗi 404 hoặc mạng). Vui lòng kiểm tra lại URL!"}, status=404)

            # Lấy danh sách số tập raw đang có trong máy của bộ truyện hiện tại
            local_eps = set()
            if state.active_novel:
                raws = state.active_novel.list_raw_chapters()
                local_eps = {ep for ep, _ in raws}

            total_eps = len(scraper.episodes)
            all_eps = [item["ep"] for item in scraper.episodes]
            missing_eps = [ep for ep in all_eps if ep not in local_eps]

            missing_start = missing_eps[0] if missing_eps else (total_eps + 1 if total_eps > 0 else 1)
            missing_end = missing_eps[-1] if missing_eps else (total_eps if total_eps > 0 else 1)

            return web.json_response({
                "success": True,
                "code": code,
                "source": source_type,
                "title": scraper.title,
                "author": scraper.author,
                "total_episodes": total_eps,
                "local_count": len(local_eps),
                "missing_count": len(missing_eps),
                "missing_start": missing_start,
                "missing_end": missing_end,
                "missing_eps": missing_eps[:20]
            })
    except Exception as e:
        return web.json_response({"success": False, "error": f"Lỗi truy vấn Scraper: {str(e)}"}, status=500)

async def syosetu_scrape(request: web.Request) -> web.Response:
    if state.is_task_running:
        return web.json_response({"success": False, "error": "Đang có tác vụ khác đang chạy"}, status=400)

    data = await request.json()
    query = data.get("code", "").strip()
    start_ep = int(data.get("start", 1))
    end_ep = int(data.get("end", 1))
    if not query:
        return web.json_response({"success": False, "error": "Vui lòng nhập mã truyện hoặc URL Syosetu / Kakuyomu"}, status=400)

    source_type, code, scraper = get_novel_scraper(query)
    auto_created = False

    if not state.active_novel:
        # Tự động tạo dự án mới khi projects/ đang trống để người dùng mới cào được ngay 1-click
        hint_title = str(data.get("title") or "").strip()
        hint_author = str(data.get("author") or "").strip() or "Chưa rõ"
        clean_name = make_folder_slug(hint_title, fallback="") if hint_title else ""
        if not clean_name or len(clean_name.encode("utf-8")) > 180:
            clean_name = make_folder_slug(code, fallback=f"Novel_{datetime.now().strftime('%Y%m%d_%H%M%S')}")
        title_display = hint_title or clean_name
        target_dir = PROJECTS_DIR / clean_name
        try:
            if not target_dir.exists():
                _scaffold_new_novel_dir(
                    target_dir,
                    clean_name=clean_name,
                    title=title_display,
                    author=hint_author,
                    syosetu_code=code if source_type == "syosetu" else "",
                )
            state.refresh_novels()
            for n in state.novels:
                if n.name == clean_name:
                    state.active_novel = n
                    break
            if not state.active_novel:
                state.active_novel = NovelContext(target_dir)
                state.novels.append(state.active_novel)
            auto_created = True
            await state.log(f"🎉 Tự động tạo và chọn dự án mới '{clean_name}' để lưu chương Raw!", "success")
            await state.broadcast("novel_changed", {"name": state.active_novel.name})
        except OSError as e:
            return web.json_response({"success": False, "error": f"Không thể tự tạo dự án mới: {e}"}, status=400)

    novel = state.active_novel

    async def run_scrape():
        state.is_task_running = True
        try:
            await state.log(f"Bắt đầu cào raw {source_type.title()} ({code}) từ tập {start_ep} đến {end_ep}...", "info")
            import httpx
            async with httpx.AsyncClient(timeout=20.0, follow_redirects=True) as client:
                ok = await scraper.fetch_novel_info_and_toc(client)
                if not ok:
                    await state.log(f"Lỗi: Không thể kết nối tới {source_type.title()}", "error")
                    return

                to_dl = [ep for ep in scraper.episodes if start_ep <= ep["ep"] <= end_ep]
                total = len(to_dl)
                state.task_info = {"name": f"Cào Raw {source_type.title()}", "progress": 0, "total": total, "status": "running"}
                await state.broadcast("progress", {"pct": 0, "current": 0, "total": total, "title": f"Đang tải {total} chương..."})
                for idx, item in enumerate(to_dl, 1):
                    ep = item["ep"]
                    fname = f"chuong_{ep:03d}_{clean_filename(item['title'])}.txt"
                    fpath = novel.raw_dir / fname
                    if not fpath.exists():
                        content = await scraper.fetch_chapter_content(client, ep)
                        if content:
                            fpath.write_text(f"# {item['title']}\n\n{content}", encoding="utf-8")
                            await state.log(f"✓ Đã tải Tập {ep}: {item['title']} -> {fname}", "success")
                        else:
                            await state.log(f"⚠️ Không thể tải nội dung Tập {ep}", "warning")
                    else:
                        await state.log(f"⏩ Tập {ep} đã có sẵn ({fname}), bỏ qua.", "info")

                    pct = int((idx / total) * 100)
                    state.task_info = {"name": f"Cào Raw {source_type.title()}", "progress": idx, "total": total, "status": "running"}
                    await state.broadcast("progress", {"pct": pct, "current": idx, "total": total, "title": item['title']})
                    await asyncio.sleep(0.3)

            await state.log(f"🎉 Hoàn tất cào {total} chương về thư mục raw/!", "success")
            await state.log(f"📁 Vị trí thư mục raw: {novel.raw_dir}", "info")
            await state.broadcast("raw_files_updated", {"novel": novel.name})
        except Exception as e:
            await state.log(f"Lỗi khi cào raw: {e}", "error")
        finally:
            state.is_task_running = False
            state.task_info = {"name": "", "progress": 0, "total": 0, "status": "idle"}
            await state.broadcast("task_finished", {"task": "scrape"})

    state.current_task = asyncio.create_task(run_scrape())
    return web.json_response({
        "success": True,
        "message": "Đã khởi động tiến trình cào raw!",
        "auto_created": auto_created,
        "novel": novel.name,
    })

# ----------------- TRANSLATION & EDITING API -----------------
async def start_translation(request: web.Request) -> web.Response:
    if state.is_task_running:
        return web.json_response({"success": False, "error": "Đang có tác vụ khác đang chạy"}, status=400)

    data = await request.json()
    concurrency = int(data.get("concurrency", 1))
    chapters = data.get("chapters")
    sandbox_if_exists = bool(data.get("sandbox_if_exists", True))
    auto_git_sync = bool(data.get("auto_git_sync", False))

    if not state.active_novel:
        return web.json_response({"success": False, "error": "Chưa chọn bộ truyện"}, status=400)

    novel = state.active_novel
    raws = novel.list_raw_chapters()

    if chapters and isinstance(chapters, list) and len(chapters) > 0:
        chapter_set = set(int(x) for x in chapters)
        selected = [(ep, p) for ep, p in raws if ep in chapter_set]
    else:
        start_ep = int(data.get("start", 1))
        end_ep = int(data.get("end", 1))
        selected = [(ep, p) for ep, p in raws if start_ep <= ep <= end_ep]

    if not selected:
        return web.json_response({"success": False, "error": "Không tìm thấy chương raw nào phù hợp để dịch"}, status=400)

    async def run_trans():
        state.is_task_running = True
        try:
            total = len(selected)
            sem = asyncio.Semaphore(concurrency)
            await state.log(f"🚀 Khởi chạy dịch {total} tập qua {state.ai.provider} ({state.ai.model})...", "info")
            first_ep = selected[0][0]
            state.task_info = {"name": "Dịch Raw AI", "progress": 0, "total": total, "status": "running"}
            await state.broadcast("progress", {"pct": 0, "current": 0, "total": total, "ep": first_ep, "title": f"Đang dịch Tập {first_ep} ({total} tập)..."})

            done_count = 0
            success_count = 0
            normal_done_count = 0
            if concurrency <= 1:
                # Chạy tuần tự tuyệt đối (Strict Sequential): Đảm bảo 100% đúng thứ tự tập và tối ưu Cache
                for ep, p in selected:
                    if not state.is_task_running:
                        break
                    success, ep_num, fpath, msg = await translate_chapter(p, novel, state.ai, ep, sem, sandbox_if_exists=sandbox_if_exists)
                    done_count += 1
                    pct = int((done_count / total) * 100)
                    if success:
                        success_count += 1
                        if fpath.parent == novel.translated_dir:
                            normal_done_count += 1
                        await state.log(f"✅ [Tập {ep_num}] Dịch thành công: {msg}", "success")
                    else:
                        await state.log(f"❌ [Tập {ep_num}] Lỗi: {msg}", "error")

                    state.task_info = {"name": "Dịch Raw AI", "progress": done_count, "total": total, "status": "running"}
                    await state.broadcast("progress", {"pct": pct, "current": done_count, "total": total, "ep": ep_num})
            else:
                # Chạy song song với hàng đợi FIFO: Luôn lấy tập nhỏ nhất đang chờ trước
                queue = asyncio.Queue()
                for item in selected:
                    await queue.put(item)

                async def worker():
                    nonlocal done_count, success_count, normal_done_count
                    while not queue.empty() and state.is_task_running:
                        try:
                            ep, p = queue.get_nowait()
                        except asyncio.QueueEmpty:
                            break
                        success, ep_num, fpath, msg = await translate_chapter(p, novel, state.ai, ep, sem, sandbox_if_exists=sandbox_if_exists)
                        done_count += 1
                        pct = int((done_count / total) * 100)
                        if success:
                            success_count += 1
                            if fpath.parent == novel.translated_dir:
                                normal_done_count += 1
                            await state.log(f"✅ [Tập {ep_num}] Dịch thành công: {msg}", "success")
                        else:
                            await state.log(f"❌ [Tập {ep_num}] Lỗi: {msg}", "error")

                        state.task_info = {"name": "Dịch Raw AI", "progress": done_count, "total": total, "status": "running"}
                        await state.broadcast("progress", {"pct": pct, "current": done_count, "total": total, "ep": ep_num})
                        queue.task_done()

                workers = [asyncio.create_task(worker()) for _ in range(min(concurrency, total))]
                await asyncio.gather(*workers)

            await state.log(f"🎉 Hoàn tất dịch thuật {success_count}/{total} tập!", "success")
            if normal_done_count > 0:
                # 1. Tự động Auto-Sync Glossary trích xuất thực thể mới từ các chương vừa dịch (chạy trên thread nền)
                try:
                    def _run_auto_sync_blocking():
                        with _glossary_write_lock:
                            g_hist, g_files = _glossary_history(novel)
                            g_snap = g_hist.capture("Auto-Sync sau dịch", g_files)
                            synced_count = auto_sync_glossary_from_translated(novel)
                            has_raw_files = hasattr(novel, "list_raw_chapters") and len(novel.list_raw_chapters()) > 0
                            if synced_count == 0:
                                g_hist.discard_if_unchanged(g_snap, g_files)
                            elif has_raw_files:
                                g_hist.discard_if_unchanged(g_snap, g_files)
                                append_glossary_changelog(
                                    novel.glossary_dir,
                                    "Auto-Sync sau dịch",
                                    "staging",
                                    f"📥 Chuyển {synced_count} cụm 『...』 thiếu tên gốc JP vào khu chờ duyệt (.history/miner_staging.json); 0 mục thêm vào terms.md",
                                )
                            else:
                                append_glossary_changelog(novel.glossary_dir, "Auto-Sync sau dịch", "add", f"+ Tự động bổ sung {synced_count} thực thể mới từ bản dịch vào terms.md")
                            return synced_count, has_raw_files

                    synced_count, has_raw_files = await asyncio.to_thread(_run_auto_sync_blocking)
                    if synced_count > 0 and has_raw_files:
                        await state.log(
                            f"📥 Auto-Sync đã chuyển {synced_count} cụm 『...』 thiếu tên gốc JP vào .history/miner_staging.json (0 mục thêm vào terms.md).",
                            "info",
                        )
                    elif synced_count > 0:
                        await state.log(f"🔍 Tự động phát hiện và bổ sung {synced_count} thực thể Glossary mới vào từ điển terms.md!", "success")
                except Exception as sync_err:
                    await state.log(f"⚠️ Lỗi Auto-Sync Glossary tự động: {sync_err}", "warn")

                # 1b. Tự động sắp xếp lại thứ tự ### Tập N: và gộp trùng trong events.md (chạy trên thread nền)
                try:
                    def _run_norm_events_blocking():
                        with _glossary_write_lock:
                            return normalize_events_md(novel.folder, log_changelog=True)

                    ev_res = await asyncio.to_thread(_run_norm_events_blocking)
                    if ev_res.get("reordered") or ev_res.get("deduped"):
                        await state.log(
                            f"🗓️ Đã sắp xếp lại events.md ({ev_res.get('total_blocks', 0)} tập, gộp {ev_res.get('deduped', 0)} tập trùng).",
                            "info",
                        )
                except Exception as ev_err:
                    await state.log(f"⚠️ Lỗi chuẩn hóa thứ tự events.md: {ev_err}", "warn")

                # 2. Tự động đóng gói Web Đọc Truyện (chạy trên thread nền không chặn SSE)
                try:
                    act_name = novel.name if novel else None
                    b_res = await asyncio.to_thread(build_web_chapters, act_name)
                    if b_res.get("success"):
                        await state.log(f"📖 Tự động đóng gói Web Đọc: {b_res.get('active_chapters')} tập sẵn sàng!", "success")
                except Exception as wb_err:
                    await state.log(f"⚠️ Không thể đóng gói web tự động: {wb_err}", "warn")

                # 3. Tự động đẩy lên GitHub (nếu bật tùy chọn Tự động đăng Web)
                if auto_git_sync:
                    if _git_sync_lock.locked():
                        await state.log("⚠️ Bỏ qua tự động Sync Git: đang có tiến trình Git khác chạy.", "warn")
                    else:
                        async with _git_sync_lock:
                            try:
                                await state.log("☁️ Tự động Sync Git sau khi dịch xong lô...", "info")
                                g_res = await asyncio.to_thread(_run_git_sync_blocking)
                                if g_res.get("success"):
                                    await state.log(f"✅ Tự động đăng Web thành công: {g_res.get('message', 'Đã đẩy lên GitHub!')}", "success")
                                else:
                                    await state.log(f"⚠️ Tự động Sync Git chưa thành công (bản dịch & Glossary vẫn đã lưu an toàn): {g_res.get('error', 'Lỗi Git')}", "warn")
                            except Exception as git_err:
                                await state.log(f"⚠️ Lỗi tự động Sync Git: {git_err}", "warn")
            elif success_count > 0:
                await state.log("🧪 Đã lưu bản dịch lại vào thư mục riêng retranslated/ — Glossary, events.md & Web Đọc Truyện giữ nguyên 100%!", "info")
        except Exception as e:
            await state.log(f"Lỗi trong quá trình dịch: {e}", "error")
        finally:
            state.is_task_running = False
            state.task_info = {"name": "", "progress": 0, "total": 0, "status": "idle"}
            await state.broadcast("task_finished", {"task": "translate"})

    state.current_task = asyncio.create_task(run_trans())
    return web.json_response({"success": True, "message": f"Đã bắt đầu dịch {len(selected)} chương"})

async def stop_task(request: web.Request) -> web.Response:
    if state.current_task and not state.current_task.done():
        state.current_task.cancel()
        state.is_task_running = False
        state.task_info = {"name": "", "progress": 0, "total": 0, "status": "idle"}
        await state.log("⏹️ Đã dừng tác vụ đang chạy theo yêu cầu người dùng.", "warn")
        await state.broadcast("task_cancelled", {})
        return web.json_response({"success": True, "message": "Đã dừng tác vụ"})
    return web.json_response({"success": False, "message": "Không có tác vụ nào đang chạy"})

def _parse_events_md_cards(fpath: Path, fname: str) -> List[Dict[str, Any]]:
    """Đọc các mốc sự kiện từ events.md (cả bảng Markdown đầu file lẫn khối ### Tập N:)."""
    if not fpath.exists():
        return []
    content = fpath.read_text(encoding="utf-8", errors="replace")
    items: List[Dict[str, Any]] = []
    seen_tags = set()

    # 1. Table rows: | **Tập 196** | Summary | Chars | Place |
    for raw_line in content.splitlines():
        line = raw_line.strip()
        if not line.startswith("|") or line.startswith("| Tập") or line.startswith("| :---"):
            continue
        cells = [c.strip() for c in line.strip("|").split("|")]
        if len(cells) < 2:
            continue
        ep_cell = re.sub(r'\*+', '', cells[0]).strip()
        m_ep = re.search(r'(\d+)', ep_cell)
        if not m_ep:
            continue
        ep_num = m_ep.group(1)
        tag = f"EVT-{ep_num}"
        if tag in seen_tags:
            continue
        seen_tags.add(tag)
        summary_raw = cells[1].replace("<br>", "\n").strip()
        chars_raw = cells[2].strip() if len(cells) > 2 else ""
        place_raw = cells[3].strip() if len(cells) > 3 else ""
        first_bullet = re.sub(r'^[•\-\*]\s*', '', summary_raw.splitlines()[0]).strip() if summary_raw else ep_cell
        title_short = first_bullet[:68] + ("..." if len(first_bullet) > 68 else "")
        extra_attrs = [{"key": "Mốc tập", "value": ep_cell}]
        if place_raw:
            extra_attrs.append({"key": "Địa điểm", "value": place_raw})
        if chars_raw:
            extra_attrs.append({"key": "Nhân vật chính", "value": chars_raw})
        items.append({
            "tag": tag,
            "name": f"{ep_cell} — {title_short}" if title_short else ep_cell,
            "source": f"第{ep_num}話",
            "jp_raw": f"第{ep_num}話",
            "forbidden": "",
            "edit_note": summary_raw,
            "pronouns": chars_raw,
            "right2": f"Nhân vật chính: {chars_raw}\nĐịa điểm: {place_raw}".strip() if (chars_raw or place_raw) else "",
            "entity_status": "Đã kết thúc",
            "updated_at": ep_cell,
            "extra_attrs": extra_attrs,
            "raw_md": line,
            "current": ep_cell,
            "proposed": ep_cell,
            "category": "Sự kiện",
            "file": fname,
            "status": "approved",
            "note": " • ".join(p for p in (place_raw, first_bullet[:80]) if p),
        })

    # 2. ### Tập N: blocks
    for blk in re.split(r'(?=^###\s+Tập\s+\d+)', content, flags=re.M):
        lines = blk.strip().splitlines()
        if not lines:
            continue
        mh = re.match(r'^###\s+(Tập\s+(\d+))(?:\s*[:\-—]\s*(.*))?$', lines[0].strip(), re.I)
        if not mh:
            continue
        ep_label = mh.group(1).strip()
        ep_num = mh.group(2).strip()
        custom_title = (mh.group(3) or "").strip()
        tag = f"EVT-{ep_num}"
        if tag in seen_tags:
            continue
        seen_tags.add(tag)
        body_lines = [l.strip() for l in lines[1:] if l.strip()]
        summary_raw = "\n".join(body_lines)
        first_line = re.sub(r'^[•\-\*]\s*', '', body_lines[0]).strip() if body_lines else ""
        title_short = custom_title or (first_line[:68] + ("..." if len(first_line) > 68 else ""))
        items.append({
            "tag": tag,
            "name": f"{ep_label} — {title_short}" if title_short else ep_label,
            "source": f"第{ep_num}話",
            "jp_raw": f"第{ep_num}話",
            "forbidden": "",
            "edit_note": summary_raw,
            "pronouns": "",
            "right2": "",
            "entity_status": "Đã kết thúc",
            "updated_at": ep_label,
            "extra_attrs": [{"key": "Mốc tập", "value": ep_label}],
            "raw_md": blk.strip(),
            "current": ep_label,
            "proposed": ep_label,
            "category": "Sự kiện",
            "file": fname,
            "status": "approved",
            "note": first_line[:100] if first_line else ep_label,
        })

    return items


GLOSSARY_CORE_KEYS = {
    "id", "loại", "thân_phận",
    "tên_chuẩn", "ten_chuan", "tên_gốc_jp", "tên_gốc", "tránh_dịch", "tránh_dịch_thành",
    "trạng_thái", "trạng_thái_nhân_vật", "cập_nhật", "cập_nhật_tại",
    "ghi_chú", "thông_tin_thêm", "xưng_hô", "xưng_hô_chi_tiết",
    "bối_cảnh", "cơ_cấu", "diễn_biến", "hệ_quả", "mô_tả", "vai_trò", "hiệu_ứng", "nhóm mục"
}

GLOSSARY_NON_ENTITY_FILES = {
    "entity_index.md", "readme.md", "changelog.md",
    "glossary_audit_log.md", "relationship_timeline.md", "pronouns.md",
}


def _is_safe_glossary_md(filename: str) -> bool:
    return bool(filename) and Path(filename).name == filename and filename.lower().endswith(".md") and not filename.startswith(".")


def _iter_glossary_entity_files(gdir: Path) -> List[Path]:
    """Quét động toàn bộ file .md thực thể trong thư mục glossary/ của dự án đang chọn (luôn xếp events.md ở cuối)."""
    if not gdir.exists():
        return []
    priority = ["characters.md", "factions_orgs.md", "terms.md"]
    by_name = {
        p.name: p for p in gdir.iterdir()
        if p.is_file() and _is_safe_glossary_md(p.name) and p.name.lower() not in GLOSSARY_NON_ENTITY_FILES
    }
    events_path = by_name.pop("events.md", None)
    ordered: List[Path] = []
    for pname in priority:
        if pname in by_name:
            ordered.append(by_name.pop(pname))
    for pname in sorted(by_name.keys()):
        ordered.append(by_name[pname])
    if events_path is not None:
        ordered.append(events_path)
    return ordered


def _infer_glossary_category(raw_loai: str, tag: str, fname: str) -> str:
    loai_low = (raw_loai or "").strip().lower()
    if loai_low:
        if "nhân vật" in loai_low:
            return "Nhân vật"
        if "tổ chức" in loai_low or "phe phái" in loai_low or "gia tộc" in loai_low:
            return "Tổ chức"
        if "địa danh" in loai_low or "quốc gia" in loai_low:
            return "Địa danh"
        if "sự kiện" in loai_low:
            return "Sự kiện"
        if "kỹ năng" in loai_low or "ma pháp" in loai_low:
            return "Kỹ năng"
        if "vật phẩm" in loai_low or "bảo vật" in loai_low:
            return "Vật phẩm"
        if "thú cưng" in loai_low or "sinh vật" in loai_low or "linh thú" in loai_low:
            return "Sinh vật / Thú cưng"
        if "ma thú" in loai_low or "quái vật" in loai_low:
            return "Ma thú"
        return raw_loai.strip().title()

    tag_up = (tag or "").upper()
    if "CHAR" in tag_up:
        return "Nhân vật"
    if "FACTION" in tag_up or "ORG" in tag_up:
        return "Tổ chức"
    if "EVT" in tag_up:
        return "Sự kiện"
    if "SKILL" in tag_up:
        return "Kỹ năng"
    if "ITEM" in tag_up:
        return "Vật phẩm"
    if "ANIMAL" in tag_up:
        return "Sinh vật / Thú cưng"
    if "MONSTER" in tag_up:
        return "Ma thú"
    if "PLACE" in tag_up:
        return "Địa danh"

    fname_low = (fname or "").lower()
    if fname_low == "animals.md":
        return "Sinh vật / Thú cưng"
    if fname_low == "locations.md":
        return "Địa danh"
    if fname_low == "characters.md":
        return "Nhân vật"
    if fname_low == "factions_orgs.md":
        return "Tổ chức"
    if fname_low == "events.md":
        return "Sự kiện"
    return "Thuật ngữ"


def _clean_section_heading(raw_heading: str) -> str:
    """Loại bỏ tiền tố markdown/emoji khỏi tiêu đề nhóm mục."""
    s = re.sub(r'^[#\s]+', '', raw_heading or '').strip()
    s = re.sub(r'[\U00010000-\U0010ffff\u2600-\u27bf\ufe0f]+', '', s).strip()
    return re.sub(r'\s{2,}', ' ', s)


def _split_nested_glossary_text(text: str, fname: str) -> Dict[str, Any]:
    """Tách các cặp `Nhãn: Giá trị` lồng trong mô_tả / chi_tiết theo `•` hoặc xuống dòng."""
    prose: List[str] = []
    right2_parts: List[str] = []
    nested_attrs: List[Dict[str, str]] = []
    seen_keys = set()

    chunks = [c.strip() for c in re.split(r'\s*•\s*|\n+', text or '') if c.strip()]
    for seg in chunks:
        km = re.match(r'^([A-Za-zÀ-ỹ0-9\s/\-_()]{2,36}):\s*(.+)$', seg)
        if not km:
            prose.append(seg)
            continue
        lbl = km.group(1).strip()
        val = km.group(2).strip()
        lbl_low = lbl.lower()

        if lbl_low in ("hiệu ứng", "giới hạn", "hiệu ứng & giới hạn"):
            right2_parts.append(f"{lbl}: {val}")
        elif lbl_low in ("cơ cấu", "thành viên", "thành viên chủ chốt") and fname == "factions_orgs.md":
            right2_parts.append(f"{lbl}: {val}")
        elif lbl_low == "ghi chú":
            cleaned = re.sub(r'^(?:CÒN SỐNG|ĐÃ CHẾT)\s*', '', val, flags=re.I).strip()
            if cleaned.startswith("(") and cleaned.endswith(")"):
                cleaned = cleaned[1:-1].strip()
            if cleaned and "vai trò cốt truyện" not in seen_keys:
                seen_keys.add("vai trò cốt truyện")
                nested_attrs.append({"key": "Vai trò cốt truyện", "value": cleaned, "origin": "nested"})
        elif lbl_low not in GLOSSARY_CORE_KEYS and lbl_low not in seen_keys:
            seen_keys.add(lbl_low)
            nested_attrs.append({"key": lbl, "value": val, "origin": "nested"})
        else:
            prose.append(seg)

    return {
        "prose": "\n".join(prose),
        "right2": "\n".join(right2_parts),
        "nested_attrs": nested_attrs,
    }


def _parse_glossary_file_cards(fpath: Path, fname: str) -> List[Dict[str, Any]]:
    """Đọc các thẻ thực thể từ file markdown kèm tên gốc JP, từ cấm, trạng thái, nhóm mục và thuộc tính mở rộng."""
    if not fpath.exists():
        return []
    if fname == "events.md":
        evt_items = _parse_events_md_cards(fpath, fname)
        if evt_items:
            return evt_items
    content = fpath.read_text(encoding="utf-8", errors="replace")
    items = []
    current_section = ""

    for blk in re.split(r'(?=^(?:##\s*\[|###\s+|##\s+(?!\[)))', content, flags=re.M):
        blk_strip = blk.strip()
        if not blk_strip:
            continue
        lines = blk_strip.splitlines()
        first_line = lines[0].strip()

        if re.match(r'^###\s+', first_line) or re.match(r'^##\s+(?!\[)', first_line):
            sec = _clean_section_heading(first_line)
            if sec:
                current_section = sec
            continue

        m = re.match(r'^##\s*\[([^\]]+)\]\s*(.+)', first_line)
        if not m:
            continue
        tag = m.group(1).strip()
        full_name = m.group(2).strip()
        name = full_name
        mb = re.search(r'『([^』]+)』', full_name)
        if mb:
            name = mb.group(1).strip()
        elif "(" in full_name:
            name = re.sub(r'\s*\([^)]*\)\s*$', '', full_name).strip()

        jp_raw = ""
        forbidden = ""
        edit_note = ""
        identity_fallback = ""
        raw_loai = ""
        pronouns = ""
        right2 = ""
        entity_status = ""
        updated_at = ""
        needs_review = False
        extra_attrs: List[Dict[str, str]] = []
        if current_section:
            extra_attrs.append({"key": "Nhóm mục", "value": current_section, "origin": "section"})
        note_parts = []

        for ln in lines[1:]:
            fm = re.match(r'^-\s*\*\*([^:*]+):\*\*\s*(.+)$', ln.strip())
            if not fm:
                continue
            raw_k = fm.group(1).strip()
            k, v = raw_k.lower(), fm.group(2).strip()
            if k in ("id", "tên_chuẩn", "ten_chuan"):
                continue
            elif k == "loại":
                raw_loai = v
            elif k in ("tên_gốc", "tên_gốc_jp"):
                jp_raw = v
            elif k == "tránh_dịch_thành":
                forbidden = v
            elif k == "xưng_hô_chi_tiết":
                pronouns = v
                right2 = v
            elif k in ("cơ_cấu", "hiệu_ứng", "hệ_quả"):
                right2 = v
            elif k in ("trạng_thái_nhân_vật", "trạng_thái"):
                if v.strip().lower() in ("chưa_duyệt", "chua_duyet", "unreviewed"):
                    needs_review = True
                    continue
                mu = re.search(r'\(Cập nhật\s+([^)]+)\)', v, re.I)
                if mu:
                    updated_at = mu.group(1).strip()
                    entity_status = re.sub(r'\s*\(Cập nhật\s+[^)]+\)', '', v, flags=re.I).strip()
                else:
                    entity_status = v
                if len(note_parts) < 2:
                    note_parts.append(v[:80])
            elif k == "cập_nhật_tại":
                updated_at = v
            elif k == "thân_phận":
                identity_fallback = v
                if len(note_parts) < 2:
                    note_parts.append(v[:80])
            elif k in ("mô_tả", "chi_tiết"):
                parsed_nested = _split_nested_glossary_text(v, fname)
                if parsed_nested["nested_attrs"]:
                    existing_keys = {a["key"].lower() for a in extra_attrs}
                    for na in parsed_nested["nested_attrs"]:
                        if na["key"].lower() not in existing_keys:
                            extra_attrs.append(na)
                            existing_keys.add(na["key"].lower())
                if parsed_nested["right2"] and not right2:
                    right2 = parsed_nested["right2"]
                if not edit_note:
                    edit_note = parsed_nested["prose"] or ("" if parsed_nested["nested_attrs"] or parsed_nested["right2"] else v)
                if len(note_parts) < 2:
                    note_parts.append(v[:80])
            elif k == "vai_trò":
                edit_note = v
                if len(note_parts) < 2:
                    note_parts.append(v[:80])
            elif k not in GLOSSARY_CORE_KEYS:
                extra_attrs.append({"key": raw_k, "value": v, "origin": "field"})

        if not edit_note and identity_fallback:
            edit_note = identity_fallback

        if not jp_raw:
            ms = re.search(r'\(([^)]+)\)', full_name)
            if ms and re.search(r'[\u3040-\u30ff\u4e00-\u9fff]', ms.group(1)):
                jp_raw = ms.group(1).strip()

        cat = _infer_glossary_category(raw_loai, tag, fname)
        tag_up = tag.upper()

        if not entity_status:
            entity_status = "Hoạt động" if fname == "factions_orgs.md" else ("Canon" if fname == "terms.md" else "CÒN SỐNG")

        items.append({
            "tag": tag,
            "name": name,
            "source": jp_raw,
            "jp_raw": jp_raw,
            "forbidden": forbidden,
            "edit_note": edit_note,
            "pronouns": pronouns,
            "right2": right2,
            "entity_status": entity_status,
            "updated_at": updated_at,
            "needs_review": needs_review,
            "extra_attrs": extra_attrs,
            "raw_md": blk.strip(),
            "current": name,
            "proposed": name if "CHAR" in tag_up else f"『{name}』",
            "category": cat,
            "file": fname,
            "status": "approved",
            "note": " • ".join(note_parts),
        })
    return items


# ----------------- GLOSSARY API (LINGUAGACHA TABLE STYLE) -----------------
async def get_glossary(request: web.Request) -> web.Response:
    if not state.active_novel:
        return web.json_response({"terms": [], "characters": []})

    novel = state.active_novel
    terms = []
    for fpath in _iter_glossary_entity_files(novel.glossary_dir):
        terms.extend(_parse_glossary_file_cards(fpath, fpath.name))

    return web.json_response({
        "novel": novel.name,
        "total_terms": len(terms),
        "terms": terms[:5000]
    })

def _glossary_history(novel: NovelContext) -> tuple:
    gdir = novel.glossary_dir
    files = {
        name: gdir / name
        for name in ("terms.md", "characters.md", "factions_orgs.md", "events.md", "ENTITY_INDEX.md", "pronouns.md")
    }
    for p in _iter_glossary_entity_files(gdir):
        files.setdefault(p.name, p)
    return SnapshotHistory(gdir / ".history"), files


def _editor_history(novel: NovelContext) -> SnapshotHistory:
    return SnapshotHistory(novel.folder / ".editor_history")


async def _glossary_history_status(request: web.Request) -> web.Response:
    if not state.active_novel:
        return web.json_response({"undo_count": 0, "redo_count": 0, "next_undo": None, "next_redo": None})
    hist, _ = _glossary_history(state.active_novel)
    return web.json_response({"success": True, **hist.status()})


async def _glossary_undo_redo(request: web.Request, direction: str) -> web.Response:
    if not state.active_novel:
        return web.json_response({"success": False, "error": "Chưa chọn truyện"}, status=400)
    novel = state.active_novel
    hist, _ = _glossary_history(novel)
    res = hist.undo(novel.glossary_dir) if direction == "undo" else hist.redo(novel.glossary_dir)
    if res.get("success"):
        verb = "Hoàn tác" if direction == "undo" else "Làm lại"
        append_glossary_changelog(novel.glossary_dir, f"Studio ({verb})", direction, f"{'↩️' if direction == 'undo' else '↪️'} {verb}: {res.get('label', '')}")
        await state.log(f"↩️ {verb} Glossary: {res.get('label', '')} ({res.get('ts', '')})", "info")
    return web.json_response(res, status=200 if res.get("success") else 400)


async def get_glossary_changelog(request: web.Request) -> web.Response:
    if not state.active_novel:
        return web.json_response({"success": True, "entries": []})
    entries = read_glossary_changelog(state.active_novel.glossary_dir)
    return web.json_response({"success": True, "entries": entries})


async def get_glossary_snapshots(request: web.Request) -> web.Response:
    if not state.active_novel:
        return web.json_response({"success": True, "snapshots": [], "undo_count": 0, "redo_count": 0})
    hist, files = _glossary_history(state.active_novel)
    return web.json_response({
        "success": True,
        "snapshots": summarize_glossary_snapshots(hist, files),
        **hist.status(),
    })


async def restore_glossary_snapshot(request: web.Request) -> web.Response:
    if not state.active_novel:
        return web.json_response({"success": False, "error": "Chưa chọn truyện"}, status=400)
    try:
        data = await request.json()
    except Exception:
        data = {}
    snap_id = str(data.get("snap_id") or "").strip()
    if not snap_id:
        return web.json_response({"success": False, "error": "Thiếu snap_id"}, status=400)
    novel = state.active_novel
    hist, _ = _glossary_history(novel)
    res = hist.restore_to(snap_id, novel.glossary_dir)
    if res.get("success"):
        steps = res.get("steps", 1)
        append_glossary_changelog(
            novel.glossary_dir,
            "Studio (Khôi phục mốc)",
            "undo",
            f"↩️ Khôi phục Glossary về mốc [{snap_id}] ({steps} bước): {res.get('label', '')}",
        )
        await state.log(f"↩️ Khôi phục Glossary về mốc [{snap_id}] ({steps} bước)", "info")
    return web.json_response(res, status=200 if res.get("success") else 400)


async def _editor_history_status(request: web.Request) -> web.Response:
    if not state.active_novel:
        return web.json_response({"undo_count": 0, "redo_count": 0, "next_undo": None, "next_redo": None})
    hist = _editor_history(state.active_novel)
    return web.json_response({"success": True, **hist.status()})


async def _editor_undo_redo(request: web.Request, direction: str) -> web.Response:
    if not state.active_novel:
        return web.json_response({"success": False, "error": "Chưa chọn truyện"}, status=400)
    novel = state.active_novel
    hist = _editor_history(novel)
    res = hist.undo(novel.folder) if direction == "undo" else hist.redo(novel.folder)
    if res.get("success"):
        verb = "Hoàn tác" if direction == "undo" else "Làm lại"
        await state.log(f"↩️ {verb} Biên Tập Chương: {res.get('label', '')} ({res.get('ts', '')})", "info")
    return web.json_response(res, status=200 if res.get("success") else 400)


async def auto_sync_glossary(request: web.Request) -> web.Response:
    if not state.active_novel:
        return web.json_response({"success": False, "error": "Chưa chọn truyện"}, status=400)

    try:
        novel = state.active_novel
        def _sync_manual_blocking():
            with _glossary_write_lock:
                hist, files = _glossary_history(novel)
                snap_id = hist.capture("Auto-Sync Glossary", files)
                count = auto_sync_glossary_from_translated(novel)
                has_raw = hasattr(novel, "list_raw_chapters") and len(novel.list_raw_chapters()) > 0
                if count == 0 or has_raw:
                    hist.discard_if_unchanged(snap_id, files)
                if count > 0 and has_raw:
                    append_glossary_changelog(novel.glossary_dir, "Auto-Sync Glossary", "staging", f"📥 Chuyển {count} cụm 『...』 thiếu tên gốc JP vào .history/miner_staging.json")
                elif count > 0:
                    append_glossary_changelog(novel.glossary_dir, "Auto-Sync Glossary", "add", f"+ Quét bổ sung {count} thực thể mới vào terms.md")
                return count, has_raw, hist.status()

        count, has_raw, h_status = await asyncio.to_thread(_sync_manual_blocking)
        if count > 0 and has_raw:
            await state.log(f"📥 Auto-Sync đã chuyển {count} cụm 『...』 thiếu tên gốc JP vào .history/miner_staging.json (0 mục thêm vào terms.md).", "info")
        else:
            await state.log(f"🔍 Auto-Sync đã quét và bổ sung {count} thực thể mới vào Glossary!", "success")
        return web.json_response({"success": True, "count": count, **h_status})
    except Exception as e:
        return web.json_response({"success": False, "error": str(e)}, status=500)


async def reorganize_glossary_handler(request: web.Request) -> web.Response:
    if not state.active_novel:
        return web.json_response({"success": False, "error": "Chưa chọn truyện"}, status=400)

    try:
        from tools.src.services.reorganize_glossary import reorganize_novel_glossary
        novel = state.active_novel
        hist, files = _glossary_history(novel)
        snap_id = hist.capture("Dọn Rác Glossary", files)
        stats = reorganize_novel_glossary(novel.folder)
        if not hist.discard_if_unchanged(snap_id, files):
            append_glossary_changelog(novel.glossary_dir, "Dọn Rác Glossary", "cleanup", f"🧹 Chuẩn hóa: {stats.get('skills', 0)} kỹ năng, {stats.get('items', 0)} vật phẩm, {stats.get('terms', 0)} thuật ngữ")
        await state.log(
            f"🧹 Dọn rác Glossary xong: {stats.get('skills', 0)} kỹ năng, {stats.get('items', 0)} vật phẩm, {stats.get('terms', 0)} thuật ngữ.",
            "success"
        )
        return web.json_response({"success": True, "stats": stats, **hist.status()})
    except Exception as e:
        return web.json_response({"success": False, "error": str(e)}, status=500)


async def scan_glossary_handler(request: web.Request) -> web.Response:
    if not state.active_novel:
        return web.json_response({"success": False, "error": "Chưa chọn truyện"}, status=400)
    try:
        from tools.src.services.glossary_scanner import scan_glossary_health
        res = await asyncio.to_thread(scan_glossary_health, state.active_novel)
        return web.json_response(res)
    except Exception as e:
        return web.json_response({"success": False, "error": str(e)}, status=500)


async def repair_glossary_handler(request: web.Request) -> web.Response:
    if not state.active_novel:
        return web.json_response({"success": False, "error": "Chưa chọn truyện"}, status=400)
    try:
        data = await request.json()
        mode = str(data.get("mode", "dedupe")).strip().lower()
        novel = state.active_novel
        hist, files = _glossary_history(novel)

        if mode == "dedupe":
            from tools.src.services.glossary_scanner import dedupe_glossary
            snap_id = hist.capture("Gộp Trùng Glossary", files)
            res = await asyncio.to_thread(dedupe_glossary, novel, True)
            details = res.get("details") or []
            if res.get("merged_duplicates", 0) == 0 and res.get("removed_noise", 0) == 0:
                hist.discard_if_unchanged(snap_id, files)
            else:
                hist.discard_if_unchanged(snap_id, files)
            await state.log(
                f"🧹 Gộp trùng Glossary: {res.get('merged_duplicates', 0)} thẻ trùng, {res.get('removed_noise', 0)} nhiễu.",
                "success",
            )
            for ln in details[:30]:
                await state.log(f"  • {ln}", "info")
            if len(details) > 30:
                await state.log(f"  • ... và {len(details) - 30} mục khác", "info")
            return web.json_response({"mode": mode, **res, **hist.status()})

        if mode == "reset_skipped":
            from tools.src.services.glossary_scanner import reset_backfill_skipped
            cleared = await asyncio.to_thread(reset_backfill_skipped, novel)
            await state.log(f"♻️ Đã xóa sổ nhớ thẻ trượt ({cleared} thẻ được giải phóng).", "info")
            return web.json_response({"success": True, "mode": mode, "cleared": cleared})

        if mode in ("backfill_raw", "retry_skipped"):
            if state.current_task and not state.current_task.done():
                return web.json_response({"success": False, "error": "Đang có tiến trình khác chạy ngầm"}, status=409)
            retry_mode = (mode == "retry_skipped")
            batch_size = max(5, min(150, int(data.get("batch_size", 25))))
            max_cards = max(10, min(500, int(data.get("max_cards", 120))))
            jp_window = max(150, min(1000, int(data.get("jp_window", 300))))

            async def run_backfill():
                try:
                    from tools.src.services.glossary_scanner import backfill_missing_japanese_names
                    snap_id = hist.capture("Thử Lại Thẻ Trượt" if retry_mode else "Bù Tên Gốc Từ Raw", files)
                    ai = AIClient(state.cfg, log_cb=state.log)
                    label = "thử lại thẻ trượt (né tập cũ)" if retry_mode else "quét bù tên gốc từ Raw"
                    await state.log(
                        f"🇯🇵 Bắt đầu {label} ({ai.provider}/{ai.model} • batch={batch_size}, tổng={max_cards}, cửa sổ=±{jp_window})...",
                        "info",
                    )
                    res = await backfill_missing_japanese_names(
                        novel,
                        ai,
                        batch_size=batch_size,
                        max_cards=max_cards,
                        jp_window=jp_window,
                        retry_skipped=retry_mode,
                        on_progress=lambda m: state.log(m, "info"),
                    )
                    details = res.get("details") or []
                    if res.get("updated", 0) == 0:
                        hist.discard_if_unchanged(snap_id, files)
                    else:
                        hist.discard_if_unchanged(snap_id, files)
                    await state.log(
                        f"✅ Bù tên gốc xong: +{res.get('updated', 0)} thẻ đã điền tên_gốc (kiểm tra {res.get('checked', 0)}, loại {res.get('rejected', 0)} kết quả không khớp raw).",
                        "success",
                    )
                    for ln in details[:30]:
                        await state.log(f"  • {ln}", "info")
                    await state.broadcast("glossary_repaired", {"mode": mode, **res, **hist.status()})
                except Exception as ex:
                    await state.log(f"❌ Lỗi bù tên gốc Glossary: {ex}", "error")
                finally:
                    state.current_task = None

            state.current_task = asyncio.create_task(run_backfill())
            return web.json_response({"success": True, "started": True, "mode": mode})

        return web.json_response({"success": False, "error": f"Mode không hợp lệ: {mode}"}, status=400)
    except Exception as e:
        return web.json_response({"success": False, "error": str(e)}, status=500)


async def export_glossary_handler(request: web.Request) -> web.Response:
    if not state.active_novel:
        return web.json_response({"success": False, "error": "Chưa chọn truyện"}, status=400)

    novel = state.active_novel
    entries = []
    for fname, cat in (("characters.md", "character"), ("factions_orgs.md", "faction"), ("terms.md", "term")):
        fpath = novel.glossary_dir / fname
        if not fpath.exists():
            continue
        content = fpath.read_text(encoding="utf-8", errors="replace")
        for blk in re.split(r'(?=^## \[)', content, flags=re.M):
            m = re.match(r'^##\s*\[([^\]]+)\]\s*(.+)', blk.strip())
            if not m:
                continue
            eid, title = m.group(1).strip(), m.group(2).strip()
            jp = ""
            m_jp = re.search(r'-\s*\*\*tên_gốc(?:_jp)?:\*\*\s*(.+)', blk)
            if m_jp:
                jp = m_jp.group(1).strip()
            forb = ""
            m_forb = re.search(r'-\s*\*\*tránh_dịch_thành:\*\*\s*(.+)', blk)
            if m_forb:
                forb = m_forb.group(1).strip()
            entries.append({"id": eid, "category": cat, "title": title, "jp_raw": jp, "forbidden": forb})

    fmt = (request.query.get("format") or "json").lower()
    if fmt == "txt":
        lines = [f"{e['id']}\t{e['title']}\t{e['jp_raw']}" for e in entries]
        return web.Response(
            text="\n".join(lines),
            headers={"Content-Disposition": f'attachment; filename="{novel.name}_glossary.txt"'},
            content_type="text/plain",
        )
    return web.Response(
        text=json.dumps({"novel": novel.name, "total": len(entries), "entries": entries}, ensure_ascii=False, indent=2),
        headers={"Content-Disposition": f'attachment; filename="{novel.name}_glossary.json"'},
        content_type="application/json",
    )

def _add_glossary_term_locked(
    novel: NovelContext,
    tag: str,
    vi_name: str,
    raw_name: str = "",
    forbidden: str = "",
    note: str = "",
    pronouns: str = "",
    entity_status: str = "",
    updated_at: str = "",
    extra_attrs: Optional[List[Dict[str, Any]]] = None,
    req_file: str = "",
) -> str:
    """Thực hiện trọn vòng đọc -> tính ID -> nối thẻ -> ghi nguyên tử bên trong _glossary_write_lock."""
    extra_attrs = extra_attrs or []
    if _is_safe_glossary_md(req_file) and req_file.lower() not in GLOSSARY_NON_ENTITY_FILES:
        target_name = req_file
    else:
        if tag == "CHAR":
            target_name = "characters.md"
        elif tag in ("FACTION", "ORG"):
            target_name = "factions_orgs.md"
        elif tag == "EVT":
            target_name = "events.md"
        elif tag == "ANIMAL" and (novel.glossary_dir / "animals.md").exists():
            target_name = "animals.md"
        elif tag == "PLACE" and (novel.glossary_dir / "locations.md").exists():
            target_name = "locations.md"
        else:
            target_name = "terms.md"

    target_file = novel.glossary_dir / target_name
    with _glossary_write_lock:
        g_hist, g_files = _glossary_history(novel)
        g_hist.capture(f"Thêm [{tag}] {vi_name}", g_files)
        existing = target_file.read_text(encoding="utf-8") if target_file.exists() else ""
        nums = [int(n) for n in re.findall(rf'\[{re.escape(tag)}-(\d+)\]', existing)]
        eid = f"{tag}-{(max(nums) + 1) if nums else 1:03d}"

        if target_name == "events.md":
            m_ep = re.search(r'(\d+)', updated_at or vi_name)
            ep_num = m_ep.group(1) if m_ep else str((max([int(x) for x in re.findall(r'Tập\s+(\d+)', existing)] or [0]) + 1))
            eid = f"EVT-{ep_num}"
            bullet_lines = [f"- {ln.strip().lstrip('-• ')}" for ln in note.splitlines() if ln.strip()] or [f"- {vi_name}"]
            entry = f"\n### Tập {ep_num}:\n" + "\n".join(bullet_lines) + "\n"
        elif tag == "CHAR" or target_name == "characters.md":
            raw_part = f" ({raw_name})" if raw_name else ""
            entry = f"\n## [{eid}] {vi_name}{raw_part}\n- **tên_chuẩn:** {vi_name}\n"
            if raw_name:
                entry += f"- **tên_gốc:** {raw_name}\n"
            if forbidden:
                entry += f"- **tránh_dịch_thành:** {forbidden}\n"
            st_val = entity_status or "CÒN SỐNG"
            if updated_at:
                st_val = f"{st_val} (Cập nhật {updated_at})"
            entry += f"- **trạng_thái_nhân_vật:** {st_val}\n"
            if note:
                entry += f"- **vai_trò:** {note}\n"
            if pronouns:
                entry += f"- **xưng_hô_chi_tiết:** {pronouns}\n"
            for attr in extra_attrs:
                ak = str(attr.get("key", "")).strip()
                av = str(attr.get("value", "")).strip()
                if ak and av:
                    entry += f"- **{ak}:** {av}\n"
        else:
            raw_part = f" ({raw_name})" if raw_name else ""
            entry = f"\n## [{eid}] 『{vi_name}』{raw_part}\n- **tên_chuẩn:** 『{vi_name}』\n"
            if raw_name:
                entry += f"- **tên_gốc:** {raw_name}\n"
            if forbidden:
                entry += f"- **tránh_dịch_thành:** {forbidden}\n"
            if entity_status:
                entry += f"- **trạng_thái:** {entity_status}\n"
            if updated_at:
                entry += f"- **cập_nhật_tại:** {updated_at}\n"
            if note:
                entry += f"- **mô_tả:** {note}\n"
            if pronouns:
                r2_key = "cơ_cấu" if target_name == "factions_orgs.md" else "hiệu_ứng"
                entry += f"- **{r2_key}:** {pronouns}\n"
            for attr in extra_attrs:
                ak = str(attr.get("key", "")).strip()
                av = str(attr.get("value", "")).strip()
                if ak and av:
                    entry += f"- **{ak}:** {av}\n"

        atomic_write_text(target_file, existing.rstrip() + "\n" + entry, encoding="utf-8")
        from tools.src.services.reorganize_glossary import rebuild_entity_index
        rebuild_entity_index(novel.folder)
        append_glossary_changelog(novel.glossary_dir, "Thêm thủ công", "add", f"+ Thêm [{eid}] {vi_name}")
    return eid


async def add_glossary_term(request: web.Request) -> web.Response:
    if not state.active_novel:
        return web.json_response({"success": False, "error": "Chưa chọn truyện"}, status=400)

    try:
        data = await request.json()
        tag = data.get("tag", "TERM").strip().upper()
        vi_name = data.get("vi_name", "").strip()
        raw_name = data.get("raw_name", "").strip()
        forbidden = data.get("forbidden", "").strip()
        note = data.get("note", "").strip()
        pronouns = (data.get("pronouns") or data.get("right2") or "").strip()
        entity_status = (data.get("entity_status") or "").strip()
        updated_at = (data.get("updated_at") or "").strip()
        extra_attrs = data.get("extra_attrs") if isinstance(data.get("extra_attrs"), list) else []
        req_file = (data.get("file") or "").strip()
        if not vi_name:
            return web.json_response({"success": False, "error": "Tên tiếng Việt không được để trống"}, status=400)

        eid = _add_glossary_term_locked(
            state.active_novel,
            tag=tag,
            vi_name=vi_name,
            raw_name=raw_name,
            forbidden=forbidden,
            note=note,
            pronouns=pronouns,
            entity_status=entity_status,
            updated_at=updated_at,
            extra_attrs=extra_attrs,
            req_file=req_file,
        )
        await state.log(f"✅ Đã thêm thuật ngữ mới: {vi_name} [{eid}]", "success")
        return web.json_response({"success": True, "id": eid})
    except Exception as e:
        return web.json_response({"success": False, "error": str(e)}, status=500)

def _upsert_md_field(lines: List[str], field_key: str, value: Optional[str]) -> List[str]:
    """Cập nhật, chèn hoặc xóa một dòng `- **field_key:** value` trong block thẻ."""
    if value is None:
        return lines
    prefix = f"- **{field_key}:**"
    pat = re.compile(rf'^-\s*\*\*{re.escape(field_key)}:\*\*', re.IGNORECASE)
    idx = next((i for i in range(1, len(lines)) if pat.match(lines[i].strip())), None)
    clean_val = value.strip()
    if not clean_val:
        if idx is not None:
            lines.pop(idx)
        return lines
    new_line = f"{prefix} {clean_val}"
    if idx is not None:
        lines[idx] = new_line
    else:
        lines.append(new_line)
    return lines


async def update_glossary_term(request: web.Request) -> web.Response:
    """Sửa đầy đủ tên chuẩn, tên gốc JP, từ tránh dịch, ghi chú/vai trò, xưng hô và thuộc tính mở rộng của 1 thẻ."""
    if not state.active_novel:
        return web.json_response({"success": False, "error": "Chưa chọn truyện"}, status=400)

    try:
        data = await request.json()
        tag = data.get("tag", "").strip()
        old_name = data.get("old_name", "").strip()
        new_name = data.get("new_name", "").strip()
        raw_name = data.get("raw_name")
        forbidden = data.get("forbidden")
        note = data.get("note")
        pronouns = data.get("pronouns") if data.get("pronouns") is not None else data.get("right2")
        entity_status = data.get("entity_status")
        updated_at = data.get("updated_at")
        extra_attrs = data.get("extra_attrs") if isinstance(data.get("extra_attrs"), list) else None
        removed_attr_keys = data.get("removed_attr_keys") if isinstance(data.get("removed_attr_keys"), list) else []
        new_tag_prefix = str(data.get("new_tag_prefix") or "").strip().upper()
        if new_tag_prefix == "ORG":
            new_tag_prefix = "FACTION"
        target_name = data.get("file", "terms.md").strip()
        if not _is_safe_glossary_md(target_name) or target_name.lower() in GLOSSARY_NON_ENTITY_FILES:
            target_name = "terms.md"
        if not tag or not new_name:
            return web.json_response({"success": False, "error": "Thiếu mã thẻ hoặc tên mới"}, status=400)

        fpath = state.active_novel.glossary_dir / target_name
        if not fpath.exists():
            return web.json_response({"success": False, "error": f"Không tìm thấy {target_name}"}, status=404)

        g_hist, g_files = _glossary_history(state.active_novel)

        if target_name == "events.md" and tag.upper().startswith("EVT-"):
            ep_num = tag.split("-", 1)[1].strip()
            row_pat = re.compile(rf'(^\|\s*\*\*Tập\s+{re.escape(ep_num)}\*\*\s*\|[^\n]*$)', re.M)
            blk_pat = re.compile(rf'(^###\s+Tập\s+{re.escape(ep_num)}\b[^\n]*(?:\n(?!###\s+Tập\s+|\|\s*\*\*Tập).*)*)', re.M)
            evt_updated = False
            with _glossary_write_lock:
                content = fpath.read_text(encoding="utf-8")
                rm = row_pat.search(content)
                bm = blk_pat.search(content)
                if rm:
                    g_hist.capture(f"Sửa [{tag}] {new_name}", g_files)
                    old_row = rm.group(1)
                    cells = [c.strip() for c in old_row.strip("|").split("|")]
                    ep_cell = cells[0] if cells else f"**Tập {ep_num}**"
                    summary_html = "<br>".join(l.strip() for l in (note or "").splitlines() if l.strip())
                    chars_val = next((str(a.get("value", "")).strip() for a in (extra_attrs or []) if str(a.get("key", "")).lower().startswith("nhân vật")), cells[2] if len(cells) > 2 else "")
                    place_val = next((str(a.get("value", "")).strip() for a in (extra_attrs or []) if "địa điểm" in str(a.get("key", "")).lower()), cells[3] if len(cells) > 3 else "")
                    new_row = f"| {ep_cell} | {summary_html} | {chars_val} | {place_val} |"
                    content = content.replace(old_row, new_row, 1)
                    atomic_write_text(fpath, content, encoding="utf-8")
                    evt_updated = True
                elif bm:
                    g_hist.capture(f"Sửa [{tag}] {new_name}", g_files)
                    old_blk = bm.group(1).rstrip()
                    bullet_lines = [f"- {l.strip().lstrip('-• ')}" for l in (note or "").splitlines() if l.strip()]
                    new_blk = f"### Tập {ep_num}:\n" + "\n".join(bullet_lines)
                    content = content.replace(old_blk, new_blk, 1)
                    atomic_write_text(fpath, content, encoding="utf-8")
                    evt_updated = True
            if evt_updated:
                await state.log(f"Đã cập nhật [{tag}] trong events.md", "success")
                append_glossary_changelog(state.active_novel.glossary_dir, "Sửa thủ công", "update", f"~ Sửa [{tag}] {new_name}")
                return web.json_response({"success": True})

        old_prefix = tag.split("-", 1)[0].strip().upper() if "-" in tag else ""
        valid_prefixes = {"CHAR", "FACTION", "SKILL", "ITEM", "MONSTER", "PLACE", "TERM", "ANIMAL"}
        is_reclassify = bool(
            new_tag_prefix in valid_prefixes
            and new_tag_prefix != old_prefix
            and not tag.upper().startswith("EVT-")
            and target_name != "events.md"
        )

        with _glossary_write_lock:
            content = fpath.read_text(encoding="utf-8")
            blk_pat = rf'(##\s*\[{re.escape(tag)}\][^\n]*(?:\n(?!##\s*\[).*)*)'
            m = re.search(blk_pat, content)
            if not m:
                return web.json_response({"success": False, "error": f"Không tìm thấy thẻ [{tag}]"}, status=404)

            if is_reclassify:
                gdir = state.active_novel.glossary_dir
                if new_tag_prefix == "CHAR":
                    dest_name = "characters.md"
                elif new_tag_prefix == "FACTION":
                    dest_name = "factions_orgs.md"
                elif new_tag_prefix == "PLACE":
                    dest_name = "locations.md" if (gdir / "locations.md").exists() else "terms.md"
                elif new_tag_prefix == "ANIMAL":
                    dest_name = "animals.md" if (gdir / "animals.md").exists() else "terms.md"
                else:
                    dest_name = "terms.md"
                dest_path = gdir / dest_name
                g_hist.capture(f"Đổi loại [{tag}] → {new_tag_prefix}", g_files)
                dest_txt = dest_path.read_text(encoding="utf-8") if dest_path.exists() else ""
                nums = [int(n) for n in re.findall(rf'\[{re.escape(new_tag_prefix)}-(\d+)\]', dest_txt)]
                active_tag = f"{new_tag_prefix}-{(max(nums) + 1) if nums else 1:03d}"
            else:
                dest_name = target_name
                dest_path = fpath
                active_tag = tag
                g_hist.capture(f"Sửa [{tag}] {new_name}", g_files)

            old_blk = m.group(1).rstrip()
            clean_new_name = new_name.strip("『』").strip()
            raw_clean = raw_name.strip() if isinstance(raw_name, str) else ""
            if dest_name == "characters.md":
                primary_raw = re.split(r'\s*[,/、;]\s*', raw_clean)[0].strip() if raw_clean else ""
                raw_suffix = f" ({primary_raw})" if primary_raw else ""
                new_header = f"## [{active_tag}] {clean_new_name}{raw_suffix}"
            else:
                raw_suffix = f" ({raw_clean})" if raw_clean else ""
                new_header = f"## [{active_tag}] 『{clean_new_name}』{raw_suffix}"

            lines = old_blk.splitlines()
            lines[0] = new_header
            lines = [
                ln for ln in lines
                if not re.match(r'^-\s*\*\*trạng_thái:\*\*\s*(?:chưa_duyệt|chua_duyet|unreviewed)\s*$', ln.strip(), re.I)
            ]

            if is_reclassify:
                if dest_name == "characters.md":
                    has_vt = any("**vai_trò:**" in l.lower() for l in lines[1:])
                    if not has_vt:
                        lines = [
                            re.sub(r'^-\s*\*\*mô_tả:\*\*', '- **vai_trò:**', l, flags=re.I)
                            for l in lines
                        ]
                    if not any("**trạng_thái_nhân_vật:**" in l.lower() for l in lines[1:]):
                        lines.append("- **trạng_thái_nhân_vật:** CÒN SỐNG")
                else:
                    has_mt = any("**mô_tả:**" in l.lower() for l in lines[1:])
                    if not has_mt:
                        lines = [
                            re.sub(r'^-\s*\*\*vai_trò:\*\*', '- **mô_tả:**', l, flags=re.I)
                            for l in lines
                        ]

            std_val = clean_new_name if dest_name == "characters.md" else f"『{clean_new_name}』"
            lines = _upsert_md_field(lines, "tên_chuẩn", std_val)
            jp_key = "tên_gốc_jp" if (any("**tên_gốc_jp:**" in l.lower() for l in lines[1:]) and not any("**tên_gốc:**" in l.lower() for l in lines[1:])) else "tên_gốc"
            lines = _upsert_md_field(lines, jp_key, raw_name)
            lines = _upsert_md_field(lines, "tránh_dịch_thành", forbidden)
            if entity_status is not None or updated_at is not None:
                if dest_name == "characters.md":
                    st = (entity_status or "").strip()
                    up = (updated_at or "").strip()
                    combined_st = f"{st} (Cập nhật {up})".strip() if (st and up) else (st or (f"(Cập nhật {up})" if up else ""))
                    lines = _upsert_md_field(lines, "trạng_thái_nhân_vật", combined_st)
                else:
                    if entity_status is not None:
                        lines = _upsert_md_field(lines, "trạng_thái", entity_status)
                    if updated_at is not None:
                        lines = _upsert_md_field(lines, "cập_nhật_tại", updated_at)
            if note is not None:
                has_vaitro = any("**vai_trò:**" in l.lower() for l in lines[1:])
                has_mota = any("**mô_tả:**" in l.lower() for l in lines[1:])
                has_nonempty_mota = any(re.match(r'^-\s*\*\*mô_tả:\*\*\s*\S', l.strip(), re.I) for l in lines[1:])
                has_thanphan = any("**thân_phận:**" in l.lower() for l in lines[1:])
                if dest_name == "characters.md" and has_vaitro:
                    note_key = "vai_trò"
                elif has_thanphan and not has_nonempty_mota and not has_vaitro:
                    note_key = "thân_phận"
                else:
                    note_key = "mô_tả"
                if note.strip() or note_key in ("vai_trò", "thân_phận") or not has_mota:
                    lines = _upsert_md_field(lines, note_key, note)
            if pronouns is not None:
                r2_key = "xưng_hô_chi_tiết" if dest_name == "characters.md" else ("cơ_cấu" if dest_name == "factions_orgs.md" else "hiệu_ứng")
                lines = _upsert_md_field(lines, r2_key, pronouns)
            for rk in removed_attr_keys:
                rk_clean = str(rk).strip()
                if rk_clean and rk_clean.lower() not in GLOSSARY_CORE_KEYS:
                    lines = _upsert_md_field(lines, rk_clean, "")
            if extra_attrs is not None:
                for attr in extra_attrs:
                    ak = str(attr.get("key", "")).strip()
                    av = str(attr.get("value", "")).strip()
                    origin = str(attr.get("origin", "field")).strip()
                    if origin in ("section", "nested"):
                        continue
                    if ak and ak.lower() not in GLOSSARY_CORE_KEYS:
                        lines = _upsert_md_field(lines, ak, av)

            new_blk = "\n".join(lines).rstrip()
            if dest_name == target_name:
                content = content.replace(old_blk, new_blk, 1)
                atomic_write_text(fpath, content, encoding="utf-8")
            else:
                src_cleaned, _ = re.subn(
                    rf'\n*##\s*\[{re.escape(tag)}\][^\n]*(?:\n(?!##\s*\[).*)*\n*',
                    "\n\n",
                    content,
                    count=1,
                )
                atomic_write_text(fpath, src_cleaned.strip() + "\n", encoding="utf-8")
                default_hdrs = {
                    "characters.md": "# 👥 DANH SÁCH NHÂN VẬT & MA TRẬN XƯNG HÔ",
                    "factions_orgs.md": "# 🏰 PHE PHÁI & TỔ CHỨC (FACTIONS & ORGS)",
                    "locations.md": "# 🗺️ ĐỊA DANH & THẾ GIỚI (LOCATIONS)",
                    "terms.md": "# 📖 TỪ ĐIỂN THUẬT NGỮ & CANON DATABASE",
                }
                dest_base = dest_txt.rstrip() if dest_txt.strip() else f"{default_hdrs.get(dest_name, '# GLOSSARY')}\n*Bộ truyện: {state.active_novel.name}*"
                atomic_write_text(dest_path, dest_base + "\n\n" + new_blk + "\n", encoding="utf-8")

        from tools.src.services.reorganize_glossary import rebuild_entity_index
        rebuild_entity_index(state.active_novel.folder)
        if is_reclassify:
            await state.log(f"🔄 Đã đổi loại [{tag}] → [{active_tag}] ({dest_name})", "success")
            append_glossary_changelog(state.active_novel.glossary_dir, "Sửa thủ công", "update", f"~ Đổi loại [{tag}] → [{active_tag}] {clean_new_name}")
            return web.json_response({"success": True, "new_tag": active_tag, "new_file": dest_name, **g_hist.status()})
        await state.log(f"Đã cập nhật [{tag}]: {old_name} -> {new_name}", "success")
        append_glossary_changelog(state.active_novel.glossary_dir, "Sửa thủ công", "update", f"~ Sửa [{tag}] {old_name} -> {new_name}")
        return web.json_response({"success": True, **g_hist.status()})
    except Exception as e:
        return web.json_response({"success": False, "error": str(e)}, status=500)


async def approve_glossary_review(request: web.Request) -> web.Response:
    """Đánh dấu đã duyệt các thẻ mới (gỡ cờ - **trạng_thái:** chưa_duyệt)."""
    if not state.active_novel:
        return web.json_response({"success": False, "error": "Chưa chọn truyện"}, status=400)
    try:
        data = await request.json()
        approve_all = bool(data.get("all", False))
        items = data.get("items") if isinstance(data.get("items"), list) else []
        targets_by_file: Dict[str, set] = {}
        for it in items:
            if not isinstance(it, dict):
                continue
            tag = str(it.get("tag") or "").strip().upper()
            fname = str(it.get("file") or "").strip()
            if tag:
                targets_by_file.setdefault(fname or "*", set()).add(tag)

        if not approve_all and not targets_by_file:
            return web.json_response({"success": True, "approved": 0})

        review_line_re = re.compile(r'(?m)^-\s*\*\*trạng_thái:\*\*\s*(?:chưa_duyệt|chua_duyet|unreviewed)\s*\r?\n?')
        gdir = state.active_novel.glossary_dir
        g_hist, g_files = _glossary_history(state.active_novel)
        g_snap = g_hist.capture("Duyệt thẻ Glossary", g_files)
        approved_count = 0

        with _glossary_write_lock:
            for fpath in _iter_glossary_entity_files(gdir):
                if fpath.name == "events.md":
                    continue
                if not approve_all:
                    allowed = targets_by_file.get(fpath.name, set()) | targets_by_file.get("*", set())
                    if not allowed:
                        continue
                txt = fpath.read_text(encoding="utf-8")
                if approve_all:
                    new_txt, n = review_line_re.subn("", txt)
                    if n > 0:
                        atomic_write_text(fpath, new_txt, encoding="utf-8")
                        approved_count += n
                else:
                    changed = False
                    for tag in allowed:
                        blk_pat = rf'(##\s*\[{re.escape(tag)}\][^\n]*(?:\n(?!##\s*\[).*)*)'
                        m = re.search(blk_pat, txt, re.IGNORECASE)
                        if m:
                            old_blk = m.group(1)
                            new_blk, n = review_line_re.subn("", old_blk)
                            if n > 0:
                                txt = txt.replace(old_blk, new_blk, 1)
                                approved_count += n
                                changed = True
                    if changed:
                        atomic_write_text(fpath, txt, encoding="utf-8")

        if approved_count == 0:
            g_hist.discard_if_unchanged(g_snap, g_files)
        else:
            append_glossary_changelog(state.active_novel.glossary_dir, "Duyệt thẻ mới", "update", f"✓ Đánh dấu đã duyệt {approved_count} thẻ mới")
            await state.log(f"✓ Đã duyệt {approved_count} thẻ Glossary mới", "success")
        return web.json_response({"success": True, "approved": approved_count})
    except Exception as e:
        return web.json_response({"success": False, "error": str(e)}, status=500)


async def get_glossary_raw_alerts(request: web.Request) -> web.Response:
    """GET /api/glossary/raw-alerts: Quét nhanh ngoặc & Ruby sót từ raw/ (0 tốn API)."""
    if not state.active_novel:
        return web.json_response({"success": True, "alerts": [], "total": 0, "dismissed_count": 0})
    try:
        res = await asyncio.to_thread(sync_and_get_raw_alerts, state.active_novel)
        return web.json_response({"success": True, **res})
    except Exception as e:
        return web.json_response({"success": False, "error": str(e)}, status=500)


async def dismiss_glossary_raw_alert(request: web.Request) -> web.Response:
    """POST /api/glossary/raw-alerts/dismiss: Bỏ qua một cảnh báo đỏ theo alert_key."""
    if not state.active_novel:
        return web.json_response({"success": False, "error": "Chưa chọn truyện"}, status=400)
    try:
        data = await request.json()
        alert_key = str(data.get("alert_key") or "").strip()
        res = await asyncio.to_thread(dismiss_raw_alert, state.active_novel, alert_key)
        if not res.get("success"):
            return web.json_response(res, status=400)
        return web.json_response(res)
    except Exception as e:
        return web.json_response({"success": False, "error": str(e)}, status=500)


async def restore_glossary_raw_alerts(request: web.Request) -> web.Response:
    """POST /api/glossary/raw-alerts/restore: Khôi phục toàn bộ cảnh báo đỏ đã bỏ qua."""
    if not state.active_novel:
        return web.json_response({"success": False, "error": "Chưa chọn truyện"}, status=400)
    try:
        res = await asyncio.to_thread(restore_dismissed_raw_alerts, state.active_novel)
        return web.json_response(res)
    except Exception as e:
        return web.json_response({"success": False, "error": str(e)}, status=500)


async def get_glossary_raw_alert_context(request: web.Request) -> web.Response:
    """GET /api/glossary/raw-alerts/context: Trích ngữ cảnh raw/ & translated/ (0 tốn API)."""
    if not state.active_novel:
        return web.json_response({"success": False, "error": "Chưa chọn truyện"}, status=400)
    alert_key = (request.query.get("alert_key") or "").strip()
    ch_raw = (request.query.get("chapter") or "").strip()
    chapter = int(ch_raw) if ch_raw.isdigit() else None
    if not alert_key:
        return web.json_response({"success": False, "error": "Thiếu alert_key"}, status=400)
    try:
        res = await asyncio.to_thread(get_raw_alert_context, state.active_novel, alert_key, chapter)
        return web.json_response({"success": True, **res})
    except Exception as e:
        return web.json_response({"success": False, "error": str(e)}, status=500)


async def ai_fill_raw_alert_handler(request: web.Request) -> web.Response:
    """POST /api/glossary/raw-alerts/ai-fill: Gọi model nhanh/free điền gợi ý thẻ Glossary từ ngữ cảnh."""
    try:
        import copy
        data = await request.json()
        suggested_jp = str(data.get("suggested_jp") or "").strip()
        raw_token = str(data.get("raw_token") or suggested_jp).strip()
        ruby_hint = str(data.get("ruby_hint") or "").strip()
        raw_context = str(data.get("raw_context") or "").strip()
        vi_context = str(data.get("vi_context") or "").strip()
        chapter = data.get("chapter") or ""
        model_spec = str(data.get("model") or "").strip()

        if not suggested_jp and not raw_token:
            return web.json_response({"success": False, "error": "Thiếu dữ liệu thực thể JP"}, status=400)

        cfg = copy.deepcopy(load_config())
        if "::" in model_spec:
            prov, mod_id = model_spec.split("::", 1)
            prov = prov.strip()
            mod_id = mod_id.strip()
            if mod_id and not is_text_generation_model(mod_id):
                return web.json_response(
                    {"success": False, "error": f"Model '{mod_id}' không phải model sinh văn bản/JSON. Vui lòng chọn model text khác."},
                    status=400,
                )
            if prov in ("gemini_free", "llmgate") and mod_id:
                cfg["active_provider"] = prov
                cfg.setdefault(prov, {})["model"] = mod_id
        elif model_spec:
            if not is_text_generation_model(model_spec):
                return web.json_response(
                    {"success": False, "error": f"Model '{model_spec}' không phải model sinh văn bản/JSON. Vui lòng chọn model text khác."},
                    status=400,
                )
            prov = cfg.get("active_provider", "llmgate")
            cfg.setdefault(prov, {})["model"] = model_spec

        ai_client = AIClient(cfg)
        if hasattr(ai_client, "log_cb") and ai_client.log_cb is None:
            ai_client.log_cb = state.log
        sys_prompt = (
            "Bạn là biên tập viên từ điển Light Novel Nhật-Việt. "
            "CHỈ trả về đúng 1 JSON hợp lệ (không thêm giải thích ngoài JSON) theo schema:\n"
            '{"name": "Tên tiếng Việt ngắn gọn chuẩn Light Novel", '
            '"category": "SKILL|TERM|CHAR|FACTION|LOC|ITEM|MONSTER", '
            '"description": "Mô tả & điều kiện ngắn gọn (1-2 câu)", '
            '"effects": "Hiệu ứng & giới hạn (nếu có, không rõ để rỗng)", '
            '"avoid": ["Từ tránh dịch nếu có"]}\n'
            "Quy tắc: Ưu tiên giữ đúng tên tiếng Việt đã xuất hiện trong vi_context nếu bản dịch đó chuẩn và không bị cụt/lỗi; "
            "nếu vi_context bị cụt hoặc chưa dịch thì dịch sát nghĩa từ raw_context + ruby_hint."
        )
        user_prompt = (
            f"Thực thể JP: {raw_token} (khóa chuẩn: {suggested_jp})\n"
            f"Ruby gợi ý: {ruby_hint or '(không có)'}\n"
            f"Tập: {chapter or '?'}\n"
            f"Ngữ cảnh Raw (JP):\n{raw_context or '(không có)'}\n\n"
            f"Ngữ cảnh Bản Dịch (VI):\n{vi_context or '(chưa có)'}"
        )

        try:
            reply = await asyncio.wait_for(
                ai_client.generate(
                    sys_prompt,
                    user_prompt,
                    temperature=0.2,
                    chapter_title=f"AI-Fill {suggested_jp}",
                    chapter_ep=int(chapter) if str(chapter).isdigit() else 0,
                    max_retries=2,
                    request_timeout=25.0,
                ),
                timeout=35.0,
            )
        except asyncio.TimeoutError:
            return web.json_response(
                {"success": False, "error": "Model phản hồi quá chậm (>35 giây). Hãy đổi sang model khác trong danh sách (ví dụ model bạn đang dùng ở Cài Đặt) rồi thử lại."},
                status=504,
            )
        parsed = parse_complete_json_object(reply, required_keys=("name",))
        if not parsed:
            return web.json_response(
                {"success": False, "error": "AI trả về định dạng không đọc được JSON. Vui lòng thử lại hoặc nhập tay."},
                status=502,
            )

        raw_cat = str(parsed.get("category") or "TERM").strip().upper()
        cat_map = {"LOC": "PLACE", "ORG": "FACTION"}
        norm_cat = cat_map.get(raw_cat, raw_cat)
        if norm_cat not in ("SKILL", "TERM", "CHAR", "FACTION", "PLACE", "ITEM", "MONSTER", "ANIMAL"):
            norm_cat = "TERM"
        avoid_raw = parsed.get("avoid")
        avoid_list = [str(x).strip() for x in avoid_raw if str(x).strip()] if isinstance(avoid_raw, list) else []

        return web.json_response({
            "success": True,
            "data": {
                "name": str(parsed.get("name") or "").strip(),
                "category": norm_cat,
                "description": str(parsed.get("description") or "").strip(),
                "effects": str(parsed.get("effects") or "").strip(),
                "avoid": avoid_list,
            },
        })
    except ValueError as ve:
        return web.json_response({"success": False, "error": str(ve)}, status=400)
    except Exception as e:
        msg = str(e)
        status_code = 429 if "429" in msg else 500
        if "429" in msg:
            msg = f"Model đang bị giới hạn tốc độ (429). Hãy đổi model khác hoặc nhập tay. ({msg})"
        return web.json_response({"success": False, "error": msg}, status=status_code)

async def delete_glossary_term(request: web.Request) -> web.Response:
    """Xóa 1 thẻ thực thể khỏi characters.md, factions_orgs.md, events.md hoặc terms.md."""
    if not state.active_novel:
        return web.json_response({"success": False, "error": "Chưa chọn truyện"}, status=400)

    try:
        data = await request.json()
        tag = data.get("tag", "").strip()
        target_name = data.get("file", "terms.md").strip()
        if not _is_safe_glossary_md(target_name) or target_name.lower() in GLOSSARY_NON_ENTITY_FILES:
            target_name = "terms.md"
        if not tag:
            return web.json_response({"success": False, "error": "Thiếu mã thẻ cần xóa"}, status=400)

        fpath = state.active_novel.glossary_dir / target_name
        if not fpath.exists():
            return web.json_response({"success": False, "error": f"Không tìm thấy {target_name}"}, status=404)

        with _glossary_write_lock:
            content = fpath.read_text(encoding="utf-8")
            if target_name == "events.md" and tag.upper().startswith("EVT-"):
                ep_num = tag.split("-", 1)[1].strip()
                new_content, count = re.subn(rf'\n?^\|\s*\*\*Tập\s+{re.escape(ep_num)}\*\*\s*\|[^\n]*$', "", content, count=1, flags=re.M)
                if count == 0:
                    new_content, count = re.subn(rf'\n*^###\s+Tập\s+{re.escape(ep_num)}\b[^\n]*(?:\n(?!###\s+Tập\s+|\|\s*\*\*Tập).*)*\n*', "\n\n", content, count=1, flags=re.M)
            else:
                blk_pat = rf'\n*##\s*\[{re.escape(tag)}\][^\n]*(?:\n(?!##\s*\[).*)*\n*'
                new_content, count = re.subn(blk_pat, "\n\n", content, count=1)
            if count == 0:
                return web.json_response({"success": False, "error": f"Không tìm thấy thẻ [{tag}]"}, status=404)

            g_hist, g_files = _glossary_history(state.active_novel)
            g_hist.capture(f"Xóa [{tag}]", g_files)
            atomic_write_text(fpath, new_content.strip() + "\n", encoding="utf-8")
            from tools.src.services.reorganize_glossary import rebuild_entity_index
            rebuild_entity_index(state.active_novel.folder)
        await state.log(f"🗑️ Đã xóa thẻ [{tag}] khỏi {target_name}", "warn")
        append_glossary_changelog(state.active_novel.glossary_dir, "Xóa thủ công", "delete", f"🗑️ Xóa [{tag}] khỏi {target_name}")
        return web.json_response({"success": True})
    except Exception as e:
        return web.json_response({"success": False, "error": str(e)}, status=500)


async def get_glossary_pronouns(request: web.Request) -> web.Response:
    if not state.active_novel:
        return web.json_response({"success": False, "error": "Chưa chọn truyện"}, status=400)
    novel = state.active_novel
    from tools.src.services.pronoun_memory import (
        NameResolver,
        collect_directions,
        pair_key,
        parse_pronouns_md,
    )

    pfile = novel.glossary_dir / "pronouns.md"
    text = pfile.read_text(encoding="utf-8", errors="ignore") if pfile.exists() else ""
    pairs = parse_pronouns_md(text)
    resolver = NameResolver(novel.glossary_dir / "characters.md")
    dirs = collect_directions(pairs, resolver, before_chapter=0)
    dirs_by_pkey: Dict[tuple, List[Dict[str, Any]]] = {}
    for d in dirs:
        dirs_by_pkey.setdefault(d["pair_key"], []).append(d)

    out_pairs = []
    for p in pairs:
        pk = pair_key(p.char_a, p.char_b)
        out_pairs.append({
            "char_a": p.char_a,
            "char_b": p.char_b,
            "locked": p.locked,
            "status": p.status,
            "updated_at": p.updated_at,
            "relationship": p.relationship,
            "notes": p.notes,
            "directions": [
                {
                    "speaker": d["speaker"],
                    "listener": d["listener"],
                    "speaker_self": d["speaker_self"],
                    "speaker_to_listener": d["speaker_to_listener"],
                    "temporary_address": d["temporary_address"],
                    "emotional_tone": d["emotional_tone"],
                    "latest_chapter": d["latest_chapter"],
                }
                for d in dirs_by_pkey.get(pk, [])
            ],
            "records": [
                {
                    "chapter": r.chapter,
                    "source": r.source,
                    "speaker": r.speaker,
                    "listener": r.listener,
                    "speaker_self": r.speaker_self,
                    "speaker_to_listener": r.speaker_to_listener,
                    "temporary_address": r.temporary_address,
                    "emotional_tone": r.emotional_tone,
                }
                for r in p.records
            ],
        })

    audits: List[Dict[str, Any]] = []
    history_dir = novel.logs_dir / "history"
    if history_dir.exists():
        ep_files = []
        for fp in history_dir.glob("tap_*.json"):
            m_ep = re.match(r"^tap_(\d+)\.json$", fp.name)
            if m_ep:
                ep_files.append((int(m_ep.group(1)), fp))
        ep_files.sort(key=lambda x: x[0], reverse=True)
        for ep, fp in ep_files[:30]:
            try:
                payload = json.loads(fp.read_text(encoding="utf-8", errors="ignore"))
                pa = payload.get("pronoun_audit") or {}
                lv = pa.get("lock_violations") or []
                sc = pa.get("sudden_changes") or []
                if lv or sc:
                    audits.append({
                        "ep": ep,
                        "timestamp": payload.get("timestamp", ""),
                        "lock_violations": lv,
                        "sudden_changes": sc,
                    })
            except Exception:
                pass

    return web.json_response({
        "success": True,
        "pairs": out_pairs,
        "characters": [e.canonical for e in resolver.entries],
        "audits": audits,
    })


async def save_glossary_pronoun_handler(request: web.Request) -> web.Response:
    if not state.active_novel:
        return web.json_response({"success": False, "error": "Chưa chọn truyện"}, status=400)
    try:
        data = await request.json()
        novel = state.active_novel
        from tools.src.services.pronoun_memory import save_pronoun_pair

        g_hist, g_files = _glossary_history(novel)
        label_pair = f"{data.get('char_a', '')} ↔ {data.get('char_b', '')}".strip(" ↔")
        snap = g_hist.capture(f"Lưu xưng hô {label_pair}", g_files)
        res = save_pronoun_pair(novel, data)
        if not res.get("success"):
            g_hist.discard_if_unchanged(snap, g_files)
            return web.json_response(res, status=400)
        if not res.get("changed"):
            g_hist.discard_if_unchanged(snap, g_files)
        else:
            append_glossary_changelog(
                novel.glossary_dir,
                "Xưng hô (Thủ công)",
                "update",
                f"💬 Lưu cặp xưng hô {res.get('char_a')} ↔ {res.get('char_b')}",
            )
            await state.log(f"💬 Đã lưu cặp xưng hô {res.get('char_a')} ↔ {res.get('char_b')}", "success")
        return web.json_response({**res, **g_hist.status()})
    except Exception as e:
        return web.json_response({"success": False, "error": str(e)}, status=500)


async def toggle_glossary_pronoun_lock_handler(request: web.Request) -> web.Response:
    if not state.active_novel:
        return web.json_response({"success": False, "error": "Chưa chọn truyện"}, status=400)
    try:
        data = await request.json()
        novel = state.active_novel
        char_a = str(data.get("char_a") or "").strip()
        char_b = str(data.get("char_b") or "").strip()
        locked = data.get("locked") if "locked" in data else None
        from tools.src.services.pronoun_memory import toggle_pronoun_lock

        g_hist, g_files = _glossary_history(novel)
        snap = g_hist.capture(f"Khóa/Mở khóa {char_a} ↔ {char_b}", g_files)
        res = toggle_pronoun_lock(novel, char_a, char_b, locked=locked)
        if not res.get("success"):
            g_hist.discard_if_unchanged(snap, g_files)
            return web.json_response(res, status=404)
        if not res.get("changed"):
            g_hist.discard_if_unchanged(snap, g_files)
        else:
            badge = "🔒 Khóa" if res.get("locked") else "🔓 Mở khóa"
            append_glossary_changelog(
                novel.glossary_dir,
                "Xưng hô (Thủ công)",
                "update",
                f"{badge} cặp {char_a} ↔ {char_b}",
            )
            await state.log(f"{badge} cặp xưng hô {char_a} ↔ {char_b}", "info")
        return web.json_response({**res, **g_hist.status()})
    except Exception as e:
        return web.json_response({"success": False, "error": str(e)}, status=500)


async def approve_glossary_pronouns_handler(request: web.Request) -> web.Response:
    if not state.active_novel:
        return web.json_response({"success": False, "error": "Chưa chọn truyện"}, status=400)
    try:
        try:
            data = await request.json()
        except Exception:
            data = {}
        novel = state.active_novel
        approve_all = bool(data.get("approve_all", False))
        pairs_filter = data.get("pairs")
        if not approve_all and not pairs_filter and data.get("char_a") and data.get("char_b"):
            pairs_filter = [{"char_a": str(data.get("char_a")), "char_b": str(data.get("char_b"))}]
        from tools.src.services.pronoun_memory import approve_pronoun_pairs

        g_hist, g_files = _glossary_history(novel)
        snap = g_hist.capture("Duyệt xưng hô", g_files)
        res = approve_pronoun_pairs(novel, pairs_filter=pairs_filter, approve_all=approve_all)
        if not res.get("changed"):
            g_hist.discard_if_unchanged(snap, g_files)
        else:
            cnt = res.get("approved", 0)
            append_glossary_changelog(
                novel.glossary_dir,
                "Xưng hô (Thủ công)",
                "update",
                f"✓ Duyệt {cnt} cặp xưng hô",
            )
            await state.log(f"✓ Đã duyệt {cnt} cặp xưng hô", "success")
        return web.json_response({**res, **g_hist.status()})
    except Exception as e:
        return web.json_response({"success": False, "error": str(e)}, status=500)


async def delete_glossary_pronoun_handler(request: web.Request) -> web.Response:
    if not state.active_novel:
        return web.json_response({"success": False, "error": "Chưa chọn truyện"}, status=400)
    try:
        data = await request.json()
        novel = state.active_novel
        char_a = str(data.get("char_a") or "").strip()
        char_b = str(data.get("char_b") or "").strip()
        from tools.src.services.pronoun_memory import delete_pronoun_pair

        g_hist, g_files = _glossary_history(novel)
        snap = g_hist.capture(f"Xóa xưng hô {char_a} ↔ {char_b}", g_files)
        res = delete_pronoun_pair(novel, char_a, char_b)
        if not res.get("success"):
            g_hist.discard_if_unchanged(snap, g_files)
            return web.json_response(res, status=404)
        if not res.get("changed"):
            g_hist.discard_if_unchanged(snap, g_files)
        else:
            append_glossary_changelog(
                novel.glossary_dir,
                "Xưng hô (Thủ công)",
                "delete",
                f"🗑️ Xóa cặp xưng hô {char_a} ↔ {char_b}",
            )
            await state.log(f"🗑️ Đã xóa cặp xưng hô {char_a} ↔ {char_b}", "warn")
        return web.json_response({**res, **g_hist.status()})
    except Exception as e:
        return web.json_response({"success": False, "error": str(e)}, status=500)


async def seed_glossary_pronouns_handler(request: web.Request) -> web.Response:
    if not state.active_novel:
        return web.json_response({"success": False, "error": "Chưa chọn truyện"}, status=400)
    if state.is_task_running or (state.current_task and not state.current_task.done()):
        return web.json_response({"success": False, "error": "Đang có tiến trình khác chạy ngầm"}, status=409)

    try:
        data = await request.json()
    except Exception:
        data = {}

    novel = state.active_novel
    try:
        start_ep = int(data.get("start_ep", 1))
        end_ep = int(data.get("end_ep", start_ep))
    except Exception:
        return web.json_response({"success": False, "error": "Số tập không hợp lệ"}, status=400)
    if start_ep > end_ep:
        start_ep, end_ep = end_ep, start_ep

    raw_map = {ep: p for ep, p in novel.list_raw_chapters()}
    trn_map = {ep: p for ep, p in novel.list_translated_chapters()}
    targets = []
    skipped_eps = []
    for ep in range(start_ep, end_ep + 1):
        if ep in raw_map and ep in trn_map:
            targets.append((ep, raw_map[ep], trn_map[ep]))
        else:
            skipped_eps.append(ep)

    if not targets:
        return web.json_response(
            {"success": False, "error": f"Không có tập nào đủ cả raw/ và translated/ trong khoảng {start_ep}–{end_ep}"},
            status=400,
        )

    async def run_seed():
        g_hist, g_files = _glossary_history(novel)
        snap = g_hist.capture("Quét Xưng Hô Chương Cũ", g_files)
        total = len(targets)
        total_updated = 0
        state.is_task_running = True
        state.task_info = {"name": f"Quét xưng hô Tập {start_ep}–{end_ep}", "progress": 0, "total": total, "status": "running"}
        try:
            from tools.src.services.pronoun_memory import apply_pronoun_seed_reply, build_pronoun_seed_prompts

            ai = state.ai or AIClient(state.cfg, log_cb=state.log)
            await state.log(f"⚡ Bắt đầu quét bù xưng hô {total} tập ({start_ep}→{end_ep})...", "info")
            if skipped_eps:
                await state.log(f"⏭️ Bỏ qua {len(skipped_eps)} tập thiếu raw hoặc bản dịch: {skipped_eps[:8]}", "info")

            for idx, (ep, r_path, t_path) in enumerate(targets, 1):
                if not state.is_task_running:
                    await state.log("⏹️ Đã dừng quét xưng hô chương cũ theo yêu cầu.", "warn")
                    break
                raw_txt = r_path.read_text(encoding="utf-8", errors="ignore")
                trn_txt = t_path.read_text(encoding="utf-8", errors="ignore")
                sys_p, user_p = build_pronoun_seed_prompts(novel, ep, raw_txt, trn_txt)
                reply = await ai.generate(sys_p, user_p, temperature=0.1, chapter_title=f"Seed Xưng Hô Tập {ep}", chapter_ep=ep)
                res_ep = apply_pronoun_seed_reply(novel, ep, reply or "")
                total_updated += res_ep.get("updated", 0)
                state.task_info = {"name": f"Quét xưng hô Tập {ep}", "progress": idx, "total": total, "status": "running"}
                await state.broadcast("progress", state.task_info)
                await state.log(f"💬 Seed Tập {ep}: +{res_ep.get('updated', 0)} cặp", "info")

            g_hist.discard_if_unchanged(snap, g_files)
            if total_updated > 0:
                append_glossary_changelog(
                    novel.glossary_dir,
                    "Quét Xưng Hô Chương Cũ",
                    "update",
                    f"⚡ Quét bù {total} tập ({start_ep}→{end_ep}): cập nhật {total_updated} lượt cặp xưng hô",
                )
            await state.log(f"✅ Hoàn tất quét xưng hô chương cũ: {total_updated} lượt cập nhật.", "success")
            await state.broadcast("pronouns_updated", {"updated": total_updated, **g_hist.status()})
        except asyncio.CancelledError:
            g_hist.discard_if_unchanged(snap, g_files)
            await state.log("⏹️ Tác vụ quét xưng hô đã bị hủy.", "warn")
        except Exception as ex:
            g_hist.discard_if_unchanged(snap, g_files)
            await state.log(f"❌ Lỗi quét xưng hô chương cũ: {ex}", "error")
        finally:
            state.is_task_running = False
            state.task_info = {"name": "", "progress": 0, "total": 0, "status": "idle"}
            if state.current_task is asyncio.current_task():
                state.current_task = None
            await state.broadcast("task_finished", {"task": "seed_pronouns"})

    state.current_task = asyncio.create_task(run_seed())
    return web.json_response({"success": True, "started": True, "total": len(targets), "skipped": skipped_eps})

_BLOCKED_EXEC_EXTS = {'.exe', '.bat', '.cmd', '.ps1', '.vbs', '.vbe', '.msi', '.scr', '.com', '.js', '.jse', '.wsf', '.hta'}

def _safe_resolve_in_dir(raw_path: str, base_dir: Path) -> Optional[Path]:
    """Giải quyết đường dẫn và đảm bảo nằm hoàn toàn trong base_dir."""
    if not raw_path:
        return None
    try:
        resolved = Path(raw_path).resolve()
        resolved.relative_to(base_dir.resolve())
        return resolved
    except Exception:
        return None

# ----------------- CHAPTER SIDE-BY-SIDE EDITOR API -----------------
def _collect_retranslated_map(novel: NovelContext) -> Dict[int, List[Dict[str, str]]]:
    retrans_dir = novel.folder / "retranslated"
    out: Dict[int, List[Dict[str, str]]] = {}
    if not retrans_dir.exists():
        return out
    for p in sorted(retrans_dir.glob("*.md")):
        m = re.search(r'(?:chuong|tap)_(\d+)', p.stem, re.IGNORECASE)
        if not m:
            continue
        ep = int(m.group(1))
        out.setdefault(ep, []).append({"filename": p.name, "path": str(p)})
    return out


async def get_chapters_index(request: web.Request) -> web.Response:
    if not state.active_novel:
        return web.json_response({"chapters": []})

    novel = state.active_novel
    by_ep: Dict[int, Dict[str, Any]] = {}
    for ep, p in novel.list_raw_chapters():
        by_ep.setdefault(ep, {"ep": ep, "raw": None, "translated": None, "retranslated": []})
        by_ep[ep]["raw"] = {"filename": p.name, "path": str(p)}
    for ep, p in novel.list_translated_chapters():
        by_ep.setdefault(ep, {"ep": ep, "raw": None, "translated": None, "retranslated": []})
        by_ep[ep]["translated"] = {"filename": p.name, "path": str(p)}
    for ep, rlist in _collect_retranslated_map(novel).items():
        by_ep.setdefault(ep, {"ep": ep, "raw": None, "translated": None, "retranslated": []})
        by_ep[ep]["retranslated"] = rlist

    chapters = [by_ep[ep] for ep in sorted(by_ep.keys(), reverse=True)]
    return web.json_response({"novel": novel.name, "chapters": chapters})


def _resolve_chapter_source_file(novel: NovelContext, ep: int, source: str, filename: str = "") -> Optional[Path]:
    if source == "raw":
        candidates = [p for c_ep, p in novel.list_raw_chapters() if c_ep == ep]
    elif source == "translated":
        candidates = [p for c_ep, p in novel.list_translated_chapters() if c_ep == ep]
    elif source == "retranslated":
        retrans_dir = novel.folder / "retranslated"
        candidates = [Path(item["path"]) for item in _collect_retranslated_map(novel).get(ep, [])]
        if filename and retrans_dir.exists():
            exact = _safe_resolve_in_dir(str(retrans_dir / Path(filename).name), retrans_dir)
            if exact and exact.exists():
                return exact
    else:
        return None
    if filename:
        for c in candidates:
            if c.name == Path(filename).name:
                return c
    return candidates[-1] if candidates else None


async def get_chapter_content(request: web.Request) -> web.Response:
    if not state.active_novel:
        return web.json_response({"success": False, "error": "Chưa chọn truyện"}, status=400)

    try:
        ep = int(request.query.get("ep", "0"))
    except ValueError:
        return web.json_response({"success": False, "error": "Số tập không hợp lệ"}, status=400)
    source = (request.query.get("source") or "translated").strip().lower()
    filename = (request.query.get("filename") or "").strip()

    fpath = _resolve_chapter_source_file(state.active_novel, ep, source, filename)
    if not fpath or not fpath.exists():
        return web.json_response({"success": True, "exists": False, "source": source, "ep": ep, "filename": "", "text": "", "audit": None})

    text = fpath.read_text(encoding="utf-8", errors="replace")
    audit = None
    if source in ("translated", "retranslated"):
        from tools.src.services.translator import audit_translated_chapter
        audit = audit_translated_chapter(state.active_novel, text)

    return web.json_response({
        "success": True,
        "exists": True,
        "source": source,
        "ep": ep,
        "filename": fpath.name,
        "text": text,
        "audit": audit,
    })


async def save_chapter_content(request: web.Request) -> web.Response:
    if not state.active_novel:
        return web.json_response({"success": False, "error": "Chưa chọn truyện"}, status=400)

    try:
        data = await request.json()
        source = (data.get("source") or "translated").strip().lower()
        filename = Path((data.get("filename") or "").strip()).name
        content = data.get("content")
        ep = int(data.get("ep") or 0)
        if source not in ("translated", "retranslated") or not filename or content is None:
            return web.json_response({"success": False, "error": "Chỉ hỗ trợ lưu vào translated hoặc retranslated với tên file hợp lệ"}, status=400)

        novel = state.active_novel
        base_dir = novel.translated_dir if source == "translated" else (novel.folder / "retranslated")
        base_dir.mkdir(parents=True, exist_ok=True)
        target_path = _safe_resolve_in_dir(str(base_dir / filename), base_dir)
        if not target_path or target_path.suffix.lower() != ".md":
            return web.json_response({"success": False, "error": "Đường dẫn lưu không hợp lệ"}, status=403)

        ed_hist = _editor_history(novel)
        ed_files = {f"{source}/{filename}": target_path}
        ed_snap = ed_hist.capture(f"Lưu {source}/{filename}", ed_files)
        atomic_write_text(target_path, content, encoding="utf-8")
        ed_hist.discard_if_unchanged(ed_snap, ed_files)
        from tools.src.services.translator import audit_translated_chapter
        audit = audit_translated_chapter(novel, content)
        await state.log(f"✏️ Đã lưu chỉnh sửa {source}/{filename} (Tập {ep})", "success")
        return web.json_response({"success": True, "filename": filename, "audit": audit, **ed_hist.status()})
    except Exception as e:
        return web.json_response({"success": False, "error": str(e)}, status=500)


# ----------------- EXTERNAL APPS / FOLDER OPENER -----------------
async def open_external(request: web.Request) -> web.Response:
    data = {}
    if request.can_read_body:
        try:
            data = await request.json()
        except Exception:
            data = {}

    target = (data.get("target") or request.query.get("target") or "").strip()
    novel_name = (data.get("novel") or request.query.get("novel") or "").strip()
    file_path = (data.get("path") or request.query.get("path") or "").strip()

    try:
        if target == "web_reader":
            webbrowser.open(f"http://localhost:{_ACTIVE_SERVER_PORT}/web/index.html")
        elif target == "folder":
            if novel_name:
                p = _safe_resolve_in_dir(str(PROJECTS_DIR / novel_name), PROJECTS_DIR)
                if not p:
                    return web.json_response({"success": False, "error": "Đường dẫn dự án không hợp lệ"}, status=403)
            elif state.active_novel:
                p = state.active_novel.folder
            else:
                return web.json_response({"success": False, "error": "Chưa chọn bộ truyện nào"}, status=400)
            if not p.exists():
                return web.json_response({"success": False, "error": f"Không tìm thấy thư mục dự án: {p.name}"}, status=404)
            os.startfile(str(p))
        elif target == "raw_folder":
            if novel_name:
                p = _safe_resolve_in_dir(str(PROJECTS_DIR / novel_name / "raw"), PROJECTS_DIR)
                if not p:
                    return web.json_response({"success": False, "error": "Đường dẫn thư mục raw không hợp lệ"}, status=403)
            elif state.active_novel:
                p = state.active_novel.raw_dir
            else:
                p = PROJECTS_DIR
            p.mkdir(parents=True, exist_ok=True)
            os.startfile(str(p))
        elif target == "file":
            p = _safe_resolve_in_dir(file_path, WORKSPACE_DIR)
            if not p:
                return web.json_response({"success": False, "error": "Đường dẫn file ngoài phạm vi cho phép"}, status=403)
            if p.suffix.lower() in _BLOCKED_EXEC_EXTS:
                return web.json_response({"success": False, "error": f"Không cho phép mở file thực thi ({p.suffix})"}, status=403)
            if p.exists():
                os.startfile(str(p))
        elif target == "locate_file":
            p = _safe_resolve_in_dir(file_path, WORKSPACE_DIR)
            if not p:
                return web.json_response({"success": False, "error": "Đường dẫn file ngoài phạm vi cho phép"}, status=403)
            if p.exists():
                subprocess.Popen(["explorer.exe", f"/select,{p}"])
        elif target == "retranslated_folder":
            if not state.active_novel:
                return web.json_response({"success": False, "error": "Chưa chọn bộ truyện nào"}, status=400)
            p = state.active_novel.folder / "retranslated"
            p.mkdir(parents=True, exist_ok=True)
            os.startfile(str(p))
        elif target == "workspace":
            os.startfile(str(WORKSPACE_DIR))
        elif target == "url":
            raw_url = (data.get("url") or request.query.get("url") or "").strip()
            from urllib.parse import urlparse
            parsed = urlparse(raw_url)
            host = (parsed.hostname or "").lower()
            allowed = (
                parsed.scheme == "https"
                and (host in {"github.com", "git-scm.com"} or host.endswith(".github.io"))
            )
            if not allowed:
                return web.json_response({"success": False, "error": "URL ngoài danh sách miền cho phép"}, status=403)
            webbrowser.open(raw_url)
        return web.json_response({"success": True})
    except Exception as e:
        return web.json_response({"success": False, "error": str(e)}, status=500)

# ----------------- UPLOAD TRANSLATED CHAPTERS API -----------------
async def upload_translated_chapters(request: web.Request) -> web.Response:
    if not state.active_novel:
        return web.json_response({"success": False, "error": "Chưa chọn bộ truyện nào"}, status=400)

    try:
        reader = await request.multipart()
        saved_files = []
        target_dir = state.active_novel.translated_dir
        target_dir.mkdir(parents=True, exist_ok=True)

        while True:
            field = await reader.next()
            if field is None:
                break

            filename = field.filename
            if not filename:
                continue

            clean_fn = Path(filename).name
            ext = Path(clean_fn).suffix.lower()

            if ext in [".md", ".txt", ".docx"]:
                out_path = target_dir / clean_fn
                content = await field.read(decode=False)
                out_path.write_bytes(content)
                saved_files.append(clean_fn)
            elif ext == ".zip":
                import zipfile
                import io
                zip_content = await field.read(decode=False)
                with zipfile.ZipFile(io.BytesIO(zip_content)) as z:
                    for member in z.infolist():
                        if member.is_dir():
                            continue
                        mem_path = Path(member.filename)
                        if mem_path.is_absolute() or ".." in mem_path.parts:
                            continue
                        mem_name = mem_path.name
                        mem_ext = mem_path.suffix.lower()
                        if mem_name and not mem_name.startswith(".") and mem_ext in [".md", ".txt", ".docx"]:
                            (target_dir / mem_name).write_bytes(z.read(member))
                            saved_files.append(mem_name)

        if not saved_files:
            return web.json_response({"success": False, "error": "Không tìm thấy file .md, .txt hay .docx hợp lệ nào được tải lên"}, status=400)

        # Chỉ build web local, không tự động chạy Git trong handler upload
        try:
            await asyncio.to_thread(build_web_chapters, state.active_novel.name)
        except Exception as e:
            await state.log(f"⚠️ Đã lưu file nhưng gặp lỗi build web local: {e}", "warn")

        await state.log(f"📥 Đã tải lên thành công {len(saved_files)} tập bản dịch vào '{state.active_novel.name}' và đóng gói Web local!", "success")
        await state.broadcast("raw_files_updated", {})

        return web.json_response({
            "success": True,
            "count": len(saved_files),
            "files": saved_files,
            "message": f"Đã tải lên {len(saved_files)} bản dịch và cập nhật Web local thành công!"
        })
    except Exception as e:
        await state.log(f"❌ Lỗi tải lên bản dịch: {e}", "error")
        return web.json_response({"success": False, "error": str(e)}, status=500)

_web_sync_lock = asyncio.Lock()
_git_sync_lock = asyncio.Lock()


# ----------------- STANDALONE CHAPTER SUMMARIES API (CÔ LẬP KHỎI GLOSSARY) -----------------
async def get_standalone_summaries_handler(request: web.Request) -> web.Response:
    """GET /api/summaries: Trả về danh sách tóm tắt độc lập, dải tập và cấu hình model."""
    cfg = load_config()
    active_prov = cfg.get("active_provider", "llmgate")
    configured_models: List[Dict[str, str]] = []
    gem_model = (cfg.get("gemini_free", {}).get("model") or "").strip()
    if gem_model and is_text_generation_model(gem_model):
        configured_models.append({"value": f"gemini_free::{gem_model}", "label": f"[Free] {gem_model}", "provider": "gemini_free"})
    llm_model = (cfg.get("llmgate", {}).get("model") or "").strip()
    if llm_model and is_text_generation_model(llm_model):
        configured_models.append({"value": f"llmgate::{llm_model}", "label": f"{llm_model} (LLMGate)", "provider": "llmgate"})
    default_model = f"{active_prov}::{(gem_model if active_prov == 'gemini_free' else llm_model)}"

    is_sum_running = bool(state.is_task_running and (state.task_info or {}).get("name") == "Tóm Tắt Chương")
    live_styles = await asyncio.to_thread(load_summarizer_styles)

    if not state.active_novel:
        return web.json_response({
            "success": True,
            "items": [],
            "translated_eps": [],
            "raw_eps": [],
            "styles": live_styles,
            "configured_models": configured_models,
            "default_model": default_model,
            "is_running": is_sum_running,
            "task_info": state.task_info,
        })

    novel = state.active_novel
    items = await asyncio.to_thread(load_standalone_summaries, novel)
    trans_eps = [ep for ep, _ in novel.list_translated_chapters()]
    raw_eps = [ep for ep, _ in novel.list_raw_chapters()]
    return web.json_response({
        "success": True,
        "novel": novel.name,
        "items": items,
        "translated_eps": trans_eps,
        "raw_eps": raw_eps,
        "styles": live_styles,
        "configured_models": configured_models,
        "default_model": default_model,
        "is_running": is_sum_running,
        "task_info": state.task_info,
    })


async def run_standalone_summaries_handler(request: web.Request) -> web.Response:
    """POST /api/summaries/run: Chạy tóm tắt chương độc lập trên nền state.current_task + SSE."""
    if not state.active_novel:
        return web.json_response({"success": False, "error": "Chưa chọn bộ truyện"}, status=400)
    if state.is_task_running:
        return web.json_response({"success": False, "error": "Đang có tác vụ nền khác chạy (dịch/cào/tóm tắt). Vui lòng đợi hoặc bấm Dừng."}, status=409)

    try:
        import copy
        data = await request.json()
        source = str(data.get("source") or "translated").strip().lower()
        if source not in ("translated", "raw", "manual"):
            return web.json_response({"success": False, "error": "Nguồn dữ liệu không hợp lệ"}, status=400)

        mode = str(data.get("mode") or ("manual" if source == "manual" else "single")).strip().lower()
        if source == "manual":
            mode = "manual"
        elif mode not in ("single", "range"):
            mode = "single"

        live_styles = await asyncio.to_thread(load_summarizer_styles)
        style = str(data.get("style") or "concise").strip().lower()
        if style not in live_styles:
            style = next(iter(live_styles.keys()), "concise")
        custom_prompt = str(data.get("custom_prompt") or "").strip()
        if style == "custom" and not custom_prompt:
            return web.json_response(
                {"success": False, "error": "Vui lòng nhập yêu cầu vào ô 'Tùy chỉnh Prompt (Lớp 2)' khi chọn phong cách Tùy chỉnh."},
                status=400,
            )
        batch_size = max(1, int(data.get("batch_size") or 5))
        model_spec = str(data.get("model") or "").strip()

        cfg = copy.deepcopy(load_config())
        used_model_label = ""
        if "::" in model_spec:
            prov, mod_id = model_spec.split("::", 1)
            prov = prov.strip()
            mod_id = mod_id.strip()
            if mod_id and not is_text_generation_model(mod_id):
                return web.json_response({"success": False, "error": f"Model '{mod_id}' không phải model sinh văn bản."}, status=400)
            if prov in ("gemini_free", "llmgate") and mod_id:
                cfg["active_provider"] = prov
                cfg.setdefault(prov, {})["model"] = mod_id
                used_model_label = mod_id
        elif model_spec:
            if not is_text_generation_model(model_spec):
                return web.json_response({"success": False, "error": f"Model '{model_spec}' không phải model sinh văn bản."}, status=400)
            prov = cfg.get("active_provider", "llmgate")
            cfg.setdefault(prov, {})["model"] = model_spec
            used_model_label = model_spec
        else:
            prov = cfg.get("active_provider", "llmgate")
            used_model_label = (cfg.get(prov, {}).get("model") or "").strip()

        novel = state.active_novel
        manual_text = str(data.get("manual_text") or "").strip()
        manual_title = str(data.get("manual_title") or "").strip()
        ep_start = int(data.get("ep_start") or 1)
        ep_end = int(data.get("ep_end") or ep_start)
        if ep_start > ep_end:
            ep_start, ep_end = ep_end, ep_start

        if source == "manual":
            if not manual_text:
                return web.json_response({"success": False, "error": "Vui lòng dán văn bản cần tóm tắt."}, status=400)
            found_chapters = [{"ep": 0, "title": manual_title or "Văn bản thủ công", "text": manual_text}]
            skipped_eps: List[int] = []
        else:
            found_chapters, skipped_eps = await asyncio.to_thread(
                collect_chapters_for_range, novel, source, ep_start, ep_end
            )
            if not found_chapters:
                return web.json_response(
                    {"success": False, "error": f"Không tìm thấy tập hợp lệ nào trong khoảng {ep_start}–{ep_end} từ nguồn '{source}'."},
                    status=400,
                )

        try:
            ai_client = AIClient(cfg, log_cb=state.log, stream_cb=state.on_stream_progress)
        except TypeError:
            ai_client = AIClient(cfg)

        async def run_sum():
            state.is_task_running = True
            cancelled = False
            run_summary_status: Dict[str, Any] = {"ok": True, "message": "", "level": "success"}
            try:
                if skipped_eps:
                    await state.log(
                        f"⏩ Tóm Tắt Chương: tự động bỏ qua {len(skipped_eps)} tập khuyết file ({', '.join(map(str, skipped_eps[:10]))}{'...' if len(skipped_eps) > 10 else ''}).",
                        "warn",
                    )

                if mode in ("manual", "range"):
                    total_steps = 1
                    label_title = (
                        found_chapters[0]["title"]
                        if mode == "manual"
                        else f"Tóm tắt gộp Tập {found_chapters[0]['ep']}–{found_chapters[-1]['ep']}"
                    )
                    state.task_info = {"name": "Tóm Tắt Chương", "progress": 0, "total": total_steps, "status": "running"}
                    await state.broadcast("progress", {"pct": 10, "current": 0, "total": total_steps, "title": f"Đang tóm tắt: {label_title}..."})
                    await state.log(f"📝 Đang chạy tóm tắt ({mode} / {source}) bằng {used_model_label}...", "info")

                    sys_p, user_p = build_summary_prompts(mode, source, style, custom_prompt, found_chapters)
                    reply = await ai_client.generate(sys_p, user_p, temperature=0.2, chapter_title=label_title, chapter_ep=found_chapters[0]["ep"])
                    if source == "raw" and is_japanese_drift(reply):
                        await state.log(f"⚠️ {label_title}: AI trả về tiếng Nhật — tự động yêu cầu chuyển sang 100% tiếng Việt...", "warn")
                        retry_u = (
                            "Bản tóm tắt dưới đây bị viết nhầm sang tiếng Nhật. "
                            "Hãy dịch/viết lại toàn bộ thành 100% TIẾNG VIỆT tự nhiên, giữ nguyên mọi sự kiện và tên riêng, không thêm lời dẫn:\n\n"
                            + reply
                        )
                        retry_reply = await ai_client.generate(sys_p, retry_u, temperature=0.2, chapter_title=f"{label_title} (VN retry)", chapter_ep=found_chapters[0]["ep"])
                        if (retry_reply or "").strip():
                            reply = retry_reply
                    item = {
                        "mode": mode,
                        "source": source,
                        "ep_start": found_chapters[0]["ep"],
                        "ep_end": found_chapters[-1]["ep"],
                        "title": label_title,
                        "style": style,
                        "model": used_model_label,
                        "content": (reply or "").strip(),
                        "updated_at": _summary_now_str(),
                    }
                    await asyncio.to_thread(upsert_summary_items, novel, [item])
                    await state.broadcast("summaries_updated", {"novel": novel.name, "saved": 1})
                    await state.broadcast("progress", {"pct": 100, "current": 1, "total": 1, "title": "Hoàn tất tóm tắt!"})
                    run_summary_status = {"ok": True, "message": f"✅ Đã lưu tóm tắt: {label_title}", "level": "success"}
                    await state.log(run_summary_status["message"], "success")
                else:
                    batches = split_chapters_into_batches(found_chapters, batch_size=batch_size, max_batch_chars=45000)
                    total_batches = len(batches)
                    total_saved = 0
                    all_missing: List[int] = []
                    batch_errors: List[str] = []
                    state.task_info = {"name": "Tóm Tắt Chương", "progress": 0, "total": total_batches, "status": "running"}
                    await state.log(
                        f"📝 Khởi chạy tóm tắt {len(found_chapters)} tập ({source}, {total_batches} lô, tối đa {batch_size} tập & 45K ký tự/lô) qua {used_model_label}...",
                        "info",
                    )

                    for b_idx, batch in enumerate(batches):
                        if not state.is_task_running:
                            break
                        b_eps = [c["ep"] for c in batch]
                        b_titles = {c["ep"]: c["title"] for c in batch}
                        b_chars = sum(len(c.get("text") or "") for c in batch)
                        b_label = f"Lô {b_idx + 1}/{total_batches} (Tập {b_eps[0]}–{b_eps[-1]}, {b_chars // 1000}K ký tự)"
                        pct_start = max(5, int((b_idx / total_batches) * 100))
                        await state.broadcast("progress", {"pct": pct_start, "current": b_idx, "total": total_batches, "title": f"Đang tóm tắt {b_label}..."})

                        try:
                            sys_p, user_p = build_summary_prompts("single", source, style, custom_prompt, batch)
                            reply = await ai_client.generate(sys_p, user_p, temperature=0.2, chapter_title=b_label, chapter_ep=b_eps[0])
                            if source == "raw" and is_japanese_drift(reply):
                                await state.log(f"⚠️ {b_label}: AI trả về tiếng Nhật — tự động yêu cầu chuyển sang 100% tiếng Việt...", "warn")
                                ep_list_str = ", ".join(str(x) for x in b_eps)
                                retry_u = (
                                    f"Bản tóm tắt dưới đây bị viết nhầm sang tiếng Nhật. "
                                    f"Hãy dịch/viết lại toàn bộ thành 100% TIẾNG VIỆT tự nhiên, giữ nguyên các mốc `<<<EP:N>>>` ({ep_list_str}) và không thêm lời dẫn:\n\n"
                                    + reply
                                )
                                retry_reply = await ai_client.generate(sys_p, retry_u, temperature=0.2, chapter_title=f"{b_label} (VN retry)", chapter_ep=b_eps[0])
                                if (retry_reply or "").strip():
                                    reply = retry_reply
                            parsed_map, missing_eps = parse_batch_summary_output(reply, b_eps)
                            batch_items = []
                            ts_now = _summary_now_str()
                            for ep in b_eps:
                                if ep in parsed_map:
                                    batch_items.append({
                                        "mode": "single",
                                        "source": source,
                                        "ep_start": ep,
                                        "ep_end": ep,
                                        "title": b_titles.get(ep) or f"Tập {ep}",
                                        "style": style,
                                        "model": used_model_label,
                                        "content": parsed_map[ep],
                                        "updated_at": ts_now,
                                    })
                            if batch_items:
                                await asyncio.to_thread(upsert_summary_items, novel, batch_items)
                                total_saved += len(batch_items)
                                await state.broadcast("summaries_updated", {"novel": novel.name, "saved": total_saved})
                                await state.log(f"✅ {b_label}: đã lưu cuốn chiếu {len(batch_items)}/{len(b_eps)} tập.", "success")
                            if missing_eps:
                                all_missing.extend(missing_eps)
                                await state.log(f"⚠️ {b_label}: AI sót mốc <<<EP:N>>> ở tập {', '.join(map(str, missing_eps))}.", "warn")
                        except asyncio.CancelledError:
                            raise
                        except Exception as b_err:
                            batch_errors.append(f"{b_label}: {b_err}")
                            await state.log(f"❌ Lỗi tại {b_label}: {b_err}", "error")

                        done_b = b_idx + 1
                        state.task_info = {"name": "Tóm Tắt Chương", "progress": done_b, "total": total_batches, "status": "running"}
                        await state.broadcast("progress", {"pct": int((done_b / total_batches) * 100), "current": done_b, "total": total_batches, "title": f"Xong {b_label}"})
                        if done_b < total_batches and state.is_task_running:
                            await asyncio.sleep(0.8)

                    if total_saved == 0 and batch_errors:
                        run_summary_status = {"ok": False, "message": f"❌ Không lưu được tập nào — {batch_errors[0]}", "level": "error"}
                    else:
                        msg_done = f"🎉 Hoàn tất tóm tắt {total_saved}/{len(found_chapters)} tập!"
                        if all_missing:
                            msg_done += f" (Sót {len(all_missing)} tập: {', '.join(map(str, all_missing[:8]))})"
                        if batch_errors:
                            msg_done += f" • {len(batch_errors)} lô gặp lỗi (xem tab Nhật Ký)"
                        run_summary_status = {
                            "ok": total_saved > 0,
                            "message": msg_done,
                            "level": "warn" if (all_missing or batch_errors) else "success",
                        }
                    await state.log(run_summary_status["message"], run_summary_status["level"])
            except asyncio.CancelledError:
                cancelled = True
                run_summary_status = {"ok": False, "message": "⏹️ Đã dừng tác vụ (các lô đã hoàn tất vẫn được lưu).", "level": "warn"}
                await state.log("⏹️ Đã dừng tác vụ Tóm Tắt Chương (các lô đã lưu cuốn chiếu vẫn được giữ nguyên).", "warn")
            except Exception as exc:
                run_summary_status = {"ok": False, "message": f"❌ Lỗi Tóm Tắt Chương: {exc}", "level": "error"}
                await state.log(run_summary_status["message"], "error")
            finally:
                state.is_task_running = False
                state.task_info = {"name": "", "progress": 0, "total": 0, "status": "idle"}
                if not cancelled:
                    await state.broadcast("task_finished", {"task": "summaries", **run_summary_status})

        state.current_task = asyncio.create_task(run_sum())
        return web.json_response({
            "success": True,
            "total_chapters": len(found_chapters),
            "skipped_eps": skipped_eps,
        })
    except Exception as e:
        return web.json_response({"success": False, "error": str(e)}, status=500)


async def delete_standalone_summary_handler(request: web.Request) -> web.Response:
    """DELETE /api/summaries/{item_id}: Xóa 1 mục khỏi standalone_summaries.json."""
    if not state.active_novel:
        return web.json_response({"success": False, "error": "Chưa chọn truyện"}, status=400)
    item_id = (request.match_info.get("item_id") or "").strip()
    res = await asyncio.to_thread(delete_standalone_summary, state.active_novel, item_id)
    if not res.get("success"):
        return web.json_response(res, status=404)
    await state.broadcast("summaries_updated", {"novel": state.active_novel.name})
    return web.json_response(res)


async def export_standalone_summaries_handler(request: web.Request) -> web.Response:
    """POST /api/summaries/export: Xuất Markdown 1 mục hoặc danh sách đang lọc."""
    if not state.active_novel:
        return web.json_response({"success": False, "error": "Chưa chọn truyện"}, status=400)
    try:
        data = await request.json()
        item_id = str(data.get("item_id") or "").strip()
        ids_list = data.get("ids") if isinstance(data.get("ids"), list) else None
        src_filter = str(data.get("source") or "").strip().lower()
        items = await asyncio.to_thread(load_standalone_summaries, state.active_novel)
        if item_id:
            items = [it for it in items if str(it.get("id") or "") == item_id]
        elif ids_list is not None:
            id_set = {str(x) for x in ids_list}
            items = [it for it in items if str(it.get("id") or "") in id_set]
        elif src_filter and src_filter != "all":
            items = [it for it in items if str(it.get("source") or "").lower() == src_filter]
        md = export_summaries_markdown(items, novel_name=state.active_novel.name)
        fname = f"tom_tat_{item_id}.md" if item_id else "tom_tat_chuong.md"
        return web.json_response({"success": True, "markdown": md, "filename": fname, "count": len(items)})
    except Exception as e:
        return web.json_response({"success": False, "error": str(e)}, status=500)


async def get_summarizer_prompt_handler(request: web.Request) -> web.Response:
    """GET /api/summaries/prompt: Đọc nội dung tools/prompts/summarizer_system.md để xem/sửa trực tiếp trên UI."""
    content = await asyncio.to_thread(load_summarizer_system_prompt)
    live_styles = await asyncio.to_thread(load_summarizer_styles)
    return web.json_response({
        "success": True,
        "content": content,
        "default_content": get_default_summarizer_system_prompt(),
        "path": "tools/prompts/summarizer_system.md",
        "styles": live_styles,
    })


async def save_summarizer_prompt_handler(request: web.Request) -> web.Response:
    """POST /api/summaries/prompt: Lưu (hoặc khôi phục mặc định) tools/prompts/summarizer_system.md."""
    try:
        data = await request.json()
        if data.get("reset"):
            content = get_default_summarizer_system_prompt()
        else:
            content = str(data.get("content") or "")
        res = await asyncio.to_thread(save_summarizer_system_prompt, content)
        if not res.get("success"):
            return web.json_response(res, status=400)
        live_styles = await asyncio.to_thread(load_summarizer_styles)
        return web.json_response({
            "success": True,
            "content": res["content"],
            "path": "tools/prompts/summarizer_system.md",
            "styles": live_styles,
        })
    except Exception as e:
        return web.json_response({"success": False, "error": str(e)}, status=500)


# ----------------- WEB READER SYNC API -----------------
async def sync_web(request: web.Request) -> web.Response:
    if _web_sync_lock.locked():
        return web.json_response({"success": False, "error": "Đang đóng gói Web, vui lòng đợi..."}, status=409)
    async with _web_sync_lock:
        try:
            active_name = state.active_novel.name if state.active_novel else None
            await state.log("⚡ Đang quét và đóng gói toàn bộ chương mới vào Web Đọc Truyện (local)...", "info")
            res = await asyncio.to_thread(build_web_chapters, active_name)
            if res.get("success"):
                msg = f"Đã đóng gói thành công {res.get('active_chapters')} chương của '{res.get('active_novel')}' vào Web Đọc Truyện!"
                await state.log(f"✅ {msg}", "success")
                return web.json_response({"success": True, "message": msg, "data": res})
            err = res.get("error", "Lỗi đóng gói Web")
            await state.log(f"❌ {err}", "error")
            return web.json_response({"success": False, "error": err}, status=500)
        except Exception as e:
            await state.log(f"❌ Lỗi đóng gói Web: {e}", "error")
            return web.json_response({"success": False, "error": str(e)}, status=500)


_REQUIRED_GITIGNORE_RULES = [
    "ai_config.json",
    "tools/ai_config.json",
    "*config.json",
    ".env",
    ".env.*",
    "*.key",
    "*.token",
    ".venv/",
    "venv/",
    "__pycache__/",
    "*.py[cod]",
    "scratch/",
    "*.tmp",
    "*.log",
    "*.bak",
    "web/api_usage_log.json",
    "projects/*/logs/",
    "projects/*/glossary/.history/",
    "projects/*/.editor_history/",
]


def _sanitize_remote_url_display(url: str) -> str:
    """Ẩn token/mật khẩu nếu có trong remote URL trước khi trả về UI."""
    raw = str(url or "").strip()
    if not raw:
        return ""
    return re.sub(r"^(https?://)[^/\s@]+@", r"\1", raw, flags=re.IGNORECASE)


def _parse_github_pages_urls(remote_url: str) -> Dict[str, str]:
    """Chuyển đổi URL GitHub (HTTPS/SSH) sang link GitHub Pages và trang cài đặt Pages."""
    clean = _sanitize_remote_url_display(remote_url)
    m = re.search(r"github\.com[:/]([^/\s@]+)/([^/\s#?]+?)(?:\.git)?/?$", clean, flags=re.IGNORECASE)
    if not m:
        return {
            "user": "",
            "repo": "",
            "pages_url": "",
            "pages_settings_url": "",
            "short_repo": clean,
        }
    user, repo = m.group(1), m.group(2)
    if repo.lower() == f"{user.lower()}.github.io":
        pages_url = f"https://{user}.github.io/"
    else:
        pages_url = f"https://{user}.github.io/{repo}/"
    return {
        "user": user,
        "repo": repo,
        "pages_url": pages_url,
        "pages_settings_url": f"https://github.com/{user}/{repo}/settings/pages",
        "short_repo": f"github.com/{user}/{repo}",
    }


def _ensure_safe_gitignore(workspace_dir: Path = WORKSPACE_DIR) -> bool:
    """Đảm bảo .gitignore luôn chặn API key (ai_config.json), .venv/, scratch/ trước khi git add."""
    gi_path = workspace_dir / ".gitignore"
    existing_text = ""
    if gi_path.exists():
        try:
            existing_text = gi_path.read_text(encoding="utf-8")
        except Exception:
            existing_text = gi_path.read_text(encoding="utf-8", errors="replace")

    existing_lines = {ln.strip() for ln in existing_text.splitlines() if ln.strip() and not ln.strip().startswith("#")}
    missing = [rule for rule in _REQUIRED_GITIGNORE_RULES if rule not in existing_lines]
    if not missing and gi_path.exists():
        return False

    block_lines = ["", "# Novel Studio Auto-Protected Rules (API Keys & Env)"] + missing + [""]
    prefix = existing_text.rstrip("\r\n")
    new_text = (prefix + "\n" + "\n".join(block_lines)) if prefix else ("\n".join(block_lines).lstrip("\n"))
    atomic_write_text(gi_path, new_text)
    return True


def _validate_git_repo_url(repo_url: str) -> tuple:
    url = str(repo_url or "").strip()
    if not url:
        return False, "Vui lòng nhập Link Repository GitHub của bạn."
    if url.startswith("-") or any(ch in url for ch in ("\n", "\r", "\t", " ")):
        return False, "Link Repository không hợp lệ (không được chứa khoảng trắng hoặc ký tự điều khiển)."
    if re.match(r"^(https?://|ssh://|git@)[^\s]+$", url, flags=re.IGNORECASE):
        return True, url
    try:
        if Path(url).exists():
            return True, url
    except Exception:
        pass
    return False, "Link Repository không hợp lệ. Hãy dán link dạng https://github.com/<user>/<repo>.git"


def _get_git_status_blocking(workspace_dir: Path = WORKSPACE_DIR) -> Dict[str, Any]:
    git_bin = shutil.which("git")
    if not git_bin:
        return {
            "git_installed": False,
            "is_repo": False,
            "connected": False,
            "remote_url": "",
            "branch": "main",
            "git_name": "",
            "git_email": "",
            "has_identity": False,
            "pages_url": "",
            "pages_settings_url": "",
            "short_repo": "",
        }

    def _git_out(args: List[str], timeout: int = 10) -> tuple:
        try:
            r = subprocess.run(
                ["git"] + args,
                cwd=str(workspace_dir),
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=timeout,
            )
            return r.returncode, (r.stdout or "").strip(), (r.stderr or "").strip()
        except Exception as e:
            return 1, "", str(e)

    is_repo = False
    if (workspace_dir / ".git").exists():
        rc_wt, out_wt, _ = _git_out(["rev-parse", "--is-inside-work-tree"])
        is_repo = (rc_wt == 0 and out_wt.lower() == "true")

    _, git_name, _ = _git_out(["config", "user.name"])
    _, git_email, _ = _git_out(["config", "user.email"])

    remote_url = ""
    branch = "main"
    if is_repo:
        rc_rem, out_rem, _ = _git_out(["remote", "get-url", "origin"])
        if rc_rem == 0:
            remote_url = out_rem
        rc_br, out_br, _ = _git_out(["symbolic-ref", "--short", "HEAD"])
        if rc_br == 0 and out_br:
            branch = out_br

    safe_remote = _sanitize_remote_url_display(remote_url)
    parsed = _parse_github_pages_urls(safe_remote)
    return {
        "git_installed": True,
        "is_repo": is_repo,
        "connected": bool(is_repo and safe_remote),
        "remote_url": safe_remote,
        "branch": branch,
        "git_name": git_name,
        "git_email": git_email,
        "has_identity": bool(git_name and git_email),
        "pages_url": parsed["pages_url"],
        "pages_settings_url": parsed["pages_settings_url"],
        "short_repo": parsed["short_repo"],
    }


def _is_git_excluded_staged_path(rel_path: str) -> bool:
    """Kiểm tra đường dẫn không bao giờ được phép commit khi Sync/Setup Git."""
    norm = str(rel_path or "").replace("\\", "/").strip().lstrip("./")
    low = norm.lower()
    if not low:
        return False
    if low == "web/api_usage_log.json":
        return True
    if low.endswith("ai_config.json") or low == "config.json" or low.endswith("/config.json"):
        return True
    if low.startswith(("scratch/", ".venv/", "venv/", "__pycache__/")):
        return True
    if low.endswith((".tmp", ".bak", ".log", ".lock")):
        return True
    return False


def _unstage_excluded_paths(run_git_fn) -> List[str]:
    """Gỡ khỏi staging mọi file tạm/log/API key mà không dùng :(exclude) gây xung đột .gitignore."""
    staged_res = run_git_fn(["diff", "--cached", "--name-only"])
    bad_paths = [
        ln.strip() for ln in (staged_res.stdout or "").splitlines()
        if _is_git_excluded_staged_path(ln)
    ]
    if not bad_paths:
        return []
    has_head = (run_git_fn(["rev-parse", "--verify", "HEAD"]).returncode == 0)
    if has_head:
        run_git_fn(["reset", "-q", "--"] + bad_paths)
    else:
        run_git_fn(["rm", "--cached", "--ignore-unmatch", "-q", "--"] + bad_paths)
    # Đảm bảo tuyệt đối file chứa API Key không nằm trong index
    secret_paths = [p for p in bad_paths if p.lower().endswith("ai_config.json")]
    if secret_paths:
        run_git_fn(["rm", "--cached", "--ignore-unmatch", "-q", "--"] + secret_paths)
    return bad_paths


def _setup_git_remote_blocking(
    workspace_dir: Path,
    repo_url: str,
    branch: str = "main",
    git_name: str = "",
    git_email: str = "",
    active_novel_name: Optional[str] = None,
) -> Dict[str, Any]:
    if not shutil.which("git"):
        return {
            "success": False,
            "status": 400,
            "error": "Máy tính này chưa cài đặt Git for Windows. Hãy tải tại git-scm.com/download/win rồi khởi động lại Studio.",
        }

    ok_url, clean_url_or_err = _validate_git_repo_url(repo_url)
    if not ok_url:
        return {"success": False, "status": 400, "error": clean_url_or_err}
    clean_url = clean_url_or_err

    clean_branch = str(branch or "main").strip() or "main"
    if clean_branch.startswith("-") or not re.fullmatch(r"[A-Za-z0-9._/-]{1,64}", clean_branch):
        return {"success": False, "status": 400, "error": "Tên nhánh Git không hợp lệ."}

    lock_file = workspace_dir / ".git" / "index.lock"
    if lock_file.exists():
        return {"success": False, "status": 409, "error": "Kho Git đang bị khóa (.git/index.lock). Vui lòng thử lại sau."}

    def _run_git(args: List[str], timeout: int = 30) -> subprocess.CompletedProcess:
        return subprocess.run(
            ["git"] + args,
            cwd=str(workspace_dir),
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
        )

    # 1. Bảo vệ .gitignore tuyệt đối trước khi stage bất kỳ file nào
    _ensure_safe_gitignore(workspace_dir)

    # 2. Khởi tạo repo nếu chưa có .git ngay tại workspace_dir
    if not (workspace_dir / ".git").exists():
        r_init = _run_git(["init", "-b", clean_branch])
        if r_init.returncode != 0:
            r_init2 = _run_git(["init"])
            if r_init2.returncode != 0:
                return {"success": False, "status": 500, "error": r_init2.stderr or r_init2.stdout or "Lỗi khởi tạo git init"}
            _run_git(["symbolic-ref", "HEAD", f"refs/heads/{clean_branch}"])

    # 3. Cấu hình thông tin tác giả cục bộ (chỉ trong repo này)
    clean_name = str(git_name or "").strip()
    clean_email = str(git_email or "").strip()
    if clean_name:
        _run_git(["config", "user.name", clean_name])
    if clean_email:
        _run_git(["config", "user.email", clean_email])

    cur_name = (_run_git(["config", "user.name"]).stdout or "").strip()
    cur_email = (_run_git(["config", "user.email"]).stdout or "").strip()
    if not cur_name or not cur_email:
        return {
            "success": False,
            "status": 400,
            "error": "Vui lòng nhập Tên hiển thị và Email GitHub để tạo commit đầu tiên.",
        }

    # 4. Gắn hoặc cập nhật remote origin
    r_rem = _run_git(["remote", "get-url", "origin"])
    if r_rem.returncode == 0:
        r_set = _run_git(["remote", "set-url", "origin", clean_url])
        if r_set.returncode != 0:
            return {"success": False, "status": 500, "error": r_set.stderr or r_set.stdout or "Lỗi cập nhật remote origin"}
    else:
        r_add_rem = _run_git(["remote", "add", "origin", clean_url])
        if r_add_rem.returncode != 0:
            return {"success": False, "status": 500, "error": r_add_rem.stderr or r_add_rem.stdout or "Lỗi gắn remote origin"}

    # 5. Best-effort đóng gói web local nếu chạy trên workspace chính
    try:
        if workspace_dir.resolve() == WORKSPACE_DIR.resolve():
            build_web_chapters(active_novel_name)
    except Exception:
        pass

    # 6. Stage an toàn (đã được .gitignore bảo vệ) + lọc gỡ file tạm/log/API Key không gây lỗi .gitignore
    r_add = _run_git(["add", "--all", "--", "."], timeout=60)
    if r_add.returncode != 0:
        return {"success": False, "status": 500, "error": r_add.stderr or r_add.stdout or "Lỗi git add"}

    _unstage_excluded_paths(_run_git)
    staged_chk = _run_git(["diff", "--cached", "--name-only"])
    leaked_cfgs = [
        ln.strip() for ln in (staged_chk.stdout or "").splitlines()
        if ln.strip().lower().endswith("ai_config.json")
    ]
    if leaked_cfgs:
        _run_git(["rm", "--cached", "--ignore-unmatch", "-q", "--"] + leaked_cfgs)
        return {
            "success": False,
            "status": 400,
            "error": f"Đã chặn đẩy file cấu hình chứa API Key ({', '.join(leaked_cfgs)}) để bảo mật.",
        }

    # 7. Commit nếu có thay đổi hoặc repo chưa có commit nào
    has_head = (_run_git(["rev-parse", "--verify", "HEAD"]).returncode == 0)
    has_staged = (_run_git(["diff", "--cached", "--quiet"]).returncode != 0)
    committed = False
    if has_staged or not has_head:
        now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        commit_args = ["commit", "-m", f"Novel Studio: Khởi tạo & Đồng bộ Web Đọc Truyện [{now_str}]"]
        if not has_staged and not has_head:
            commit_args.insert(1, "--allow-empty")
        r_commit = _run_git(commit_args, timeout=60)
        if r_commit.returncode != 0:
            return {"success": False, "status": 500, "error": r_commit.stderr or r_commit.stdout or "Lỗi git commit"}
        committed = True

    _run_git(["branch", "-M", clean_branch])

    # 8. Đẩy lên GitHub (cho phép tới 120s để Windows Git Credential Manager mở cửa sổ đăng nhập OAuth)
    try:
        r_push = _run_git(["push", "-u", "origin", clean_branch], timeout=120)
    except subprocess.TimeoutExpired:
        return {
            "success": False,
            "status": 504,
            "error": "Quá thời gian chờ xác thực GitHub (120 giây). Hãy kiểm tra cửa sổ đăng nhập GitHub có bị ẩn dưới thanh tác vụ không rồi thử lại.",
        }

    if r_push.returncode != 0:
        err_low = f"{r_push.stderr}\n{r_push.stdout}".lower()
        if any(tok in err_low for tok in ("fetch first", "non-fast-forward", "rejected", "unrelated histories")):
            try:
                r_pull = _run_git(["pull", "--rebase", "--allow-unrelated-histories", "origin", clean_branch], timeout=90)
            except subprocess.TimeoutExpired:
                return {"success": False, "status": 504, "error": "Quá thời gian chờ đồng bộ nhánh từ GitHub."}
            if r_pull.returncode != 0:
                _run_git(["rebase", "--abort"])
                return {
                    "success": False,
                    "status": 409,
                    "error": (
                        "Kho GitHub này đã có sẵn dữ liệu xung đột với thư mục hiện tại (đã hủy rebase an toàn). "
                        "Khuyên tạo 1 kho trống (không tích README) rồi kết nối lại. Chi tiết: "
                        f"{(r_pull.stderr or r_pull.stdout).strip()[:300]}"
                    ),
                }
            try:
                r_push2 = _run_git(["push", "-u", "origin", clean_branch], timeout=120)
            except subprocess.TimeoutExpired:
                return {"success": False, "status": 504, "error": "Quá thời gian chờ đẩy lên GitHub sau khi đồng bộ nhánh."}
            if r_push2.returncode != 0:
                return {
                    "success": False,
                    "status": 500,
                    "error": (r_push2.stderr or r_push2.stdout or "Lỗi đẩy lên GitHub").strip(),
                }
        else:
            return {
                "success": False,
                "status": 500,
                "error": (r_push.stderr or r_push.stdout or "Lỗi đẩy lên GitHub. Kiểm tra quyền truy cập repo hoặc đăng nhập GitHub.").strip(),
            }

    st = _get_git_status_blocking(workspace_dir)
    return {
        "success": True,
        "committed": committed,
        "message": "Đã kết nối và đẩy dữ liệu lên GitHub thành công!",
        **st,
    }


def _read_current_git_branch_fast(workspace_dir: Path = WORKSPACE_DIR) -> str:
    head_file = workspace_dir / ".git" / "HEAD"
    try:
        if head_file.exists():
            txt = head_file.read_text(encoding="utf-8", errors="ignore").strip()
            if txt.startswith("ref: refs/heads/"):
                br = txt[len("ref: refs/heads/"):].strip()
                if br:
                    return br
    except Exception:
        pass
    return "main"


def _run_git_sync_blocking() -> Dict[str, Any]:
    lock_file = WORKSPACE_DIR / ".git" / "index.lock"
    if lock_file.exists():
        return {"success": False, "status": 409, "error": "Kho Git đang bị khóa (.git/index.lock). Vui lòng thử lại sau."}

    branch = _read_current_git_branch_fast(WORKSPACE_DIR)

    def _run_git(args: List[str], timeout: Optional[int] = None) -> subprocess.CompletedProcess:
        kw: Dict[str, Any] = {
            "cwd": str(WORKSPACE_DIR),
            "capture_output": True,
            "text": True,
            "encoding": "utf-8",
            "errors": "replace",
        }
        if timeout is not None:
            kw["timeout"] = timeout
        return subprocess.run(["git"] + args, **kw)

    # Dùng `git add --all -- .` + gỡ chọn lọc sau stage để tránh lỗi Git báo
    # "The following paths are ignored by one of your .gitignore files" khi dùng :(exclude)
    add_res = _run_git(["add", "--all", "--", "."])
    if add_res.returncode != 0:
        return {"success": False, "status": 500, "error": add_res.stderr or add_res.stdout or "Lỗi git add"}

    _unstage_excluded_paths(_run_git)

    diff_chk = _run_git(["diff", "--cached", "--quiet"])
    committed = False
    if diff_chk.returncode != 0:
        now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        c_res = _run_git(["commit", "-m", f"Novel Studio: Cập nhật chương mới & Web [{now_str}]"])
        if c_res.returncode != 0:
            return {"success": False, "status": 500, "error": c_res.stderr or c_res.stdout or "Lỗi git commit"}
        committed = True

    push_res = _run_git(["push", "origin", branch], timeout=120)
    if push_res.returncode == 0:
        msg = "Đã commit và đẩy thành công lên GitHub!" if committed else "Không có thay đổi mới để commit; đã đồng bộ nhánh với GitHub."
        return {"success": True, "committed": committed, "message": msg, "output": push_res.stdout}

    pull_res = _run_git(["pull", "--rebase", "origin", branch], timeout=90)
    if pull_res.returncode != 0:
        _run_git(["rebase", "--abort"])
        return {
            "success": False,
            "status": 409,
            "error": f"Xung đột hoặc lỗi khi pull --rebase (đã tự hủy rebase an toàn): {pull_res.stderr or pull_res.stdout}",
        }

    push_res2 = _run_git(["push", "origin", branch], timeout=120)
    if push_res2.returncode == 0:
        msg = "Đã rebase và đẩy thành công lên GitHub!" if committed else "Không có thay đổi mới; đã rebase và đồng bộ GitHub."
        return {"success": True, "committed": committed, "message": msg, "output": push_res2.stdout}

    return {
        "success": False,
        "status": 500,
        "error": push_res2.stderr or push_res2.stdout or push_res.stderr or "Lỗi đẩy lên Git",
    }


# ----------------- GIT SYNC & SETUP API -----------------
async def get_git_status_handler(request: web.Request) -> web.Response:
    try:
        data = await asyncio.to_thread(_get_git_status_blocking, WORKSPACE_DIR)
        return web.json_response({"success": True, **data})
    except Exception as e:
        return web.json_response({"success": False, "error": str(e)}, status=500)


async def setup_git_remote_handler(request: web.Request) -> web.Response:
    if _git_sync_lock.locked():
        return web.json_response({"success": False, "error": "Đang xử lý đồng bộ Git, vui lòng đợi..."}, status=409)
    try:
        body = await request.json()
    except Exception:
        return web.json_response({"success": False, "error": "Dữ liệu JSON không hợp lệ."}, status=400)

    repo_url = str(body.get("repo_url") or "").strip()
    branch = str(body.get("branch") or "main").strip() or "main"
    git_name = str(body.get("git_name") or "").strip()
    git_email = str(body.get("git_email") or "").strip()

    async with _git_sync_lock:
        try:
            await state.log("☁️ Đang thiết lập kết nối GitHub & đẩy Web Đọc Truyện...", "info")
            active_name = state.active_novel.name if state.active_novel else None
            res = await asyncio.to_thread(
                _setup_git_remote_blocking,
                WORKSPACE_DIR,
                repo_url,
                branch,
                git_name,
                git_email,
                active_name,
            )
            if res.get("success"):
                pages_url = res.get("pages_url") or ""
                extra = f" | Web điện thoại: {pages_url}" if pages_url else ""
                await state.log(f"✅ {res.get('message', 'Đã kết nối GitHub thành công!')}{extra}", "success")
                return web.json_response(res)
            err_msg = res.get("error", "Lỗi thiết lập GitHub")
            await state.log(f"❌ Lỗi thiết lập GitHub: {err_msg}", "error")
            return web.json_response({"success": False, "error": err_msg}, status=int(res.get("status", 500)))
        except Exception as e:
            await state.log(f"❌ Lỗi thiết lập GitHub: {e}", "error")
            return web.json_response({"success": False, "error": str(e)}, status=500)


async def git_sync(request: web.Request) -> web.Response:
    if _git_sync_lock.locked():
        return web.json_response({"success": False, "error": "Đang đồng bộ Git, vui lòng đợi..."}, status=409)
    async with _git_sync_lock:
        try:
            await state.log("☁️ Đang đồng bộ lên GitHub...", "info")
            active_name = state.active_novel.name if state.active_novel else None
            try:
                await asyncio.to_thread(build_web_chapters, active_name)
            except Exception:
                pass

            res = await asyncio.to_thread(_run_git_sync_blocking)
            if res.get("success"):
                await state.log(f"✅ {res.get('message', 'Đã đồng bộ thành công lên GitHub!')}", "success")
                return web.json_response(res)
            err_msg = res.get("error", "Lỗi đẩy lên Git")
            await state.log(f"❌ Lỗi Git Sync: {err_msg}", "error")
            return web.json_response({"success": False, "error": err_msg}, status=int(res.get("status", 500)))
        except Exception as e:
            await state.log(f"❌ Lỗi Git Sync: {e}", "error")
            return web.json_response({"success": False, "error": str(e)}, status=500)

# ----------------- PER-NOVEL PROMPT / CANON / RESPONSE LOG API -----------------
async def get_prompt_log_files(request: web.Request) -> web.Response:
    """Liệt kê các tập có log Canon/Prompt riêng của bộ truyện đang mở."""
    if not state.active_novel:
        return web.json_response({"novel": "", "has_latest": False, "latest_ep": 0, "episodes": []})

    logs_dir = state.active_novel.logs_dir
    history_dir = logs_dir / "history"
    latest_file = logs_dir / "latest.json"

    has_latest = latest_file.exists()
    latest_ep = 0
    if has_latest:
        try:
            latest_ep = int(json.loads(latest_file.read_text(encoding="utf-8")).get("ep", 0))
        except Exception:
            latest_ep = 0

    episodes = []
    if history_dir.exists():
        for p in history_dir.glob("tap_*.json"):
            m = re.match(r'^tap_(\d+)\.json$', p.name)
            if m:
                episodes.append(int(m.group(1)))
    episodes.sort(reverse=True)
    return web.json_response({
        "novel": state.active_novel.name,
        "has_latest": has_latest,
        "latest_ep": latest_ep,
        "episodes": episodes,
    })


async def read_prompt_log(request: web.Request) -> web.Response:
    """Đọc nguyên văn các phần Canon/Prompt/AI Response của một tập từ logs/ của bộ truyện đang mở."""
    if not state.active_novel:
        return web.json_response({"success": False, "error": "Chưa chọn truyện"}, status=400)

    logs_dir = state.active_novel.logs_dir
    ep_param = (request.query.get("ep") or "latest").strip().lower()
    if ep_param == "latest":
        target = logs_dir / "latest.json"
    else:
        if not ep_param.isdigit():
            return web.json_response({"success": False, "error": "Số tập không hợp lệ"}, status=400)
        history_dir = logs_dir / "history"
        target = _safe_resolve_in_dir(str(history_dir / f"tap_{int(ep_param)}.json"), history_dir)
        if not target:
            return web.json_response({"success": False, "error": "Đường dẫn log không hợp lệ"}, status=403)

    if not target.exists():
        return web.json_response({"success": True, "exists": False, "ep": ep_param, "parts": {}})

    try:
        data = json.loads(target.read_text(encoding="utf-8"))
        return web.json_response({"success": True, "exists": True, **data})
    except Exception as e:
        return web.json_response({"success": False, "error": str(e)}, status=500)


# ----------------- TELEMETRY LOGS API -----------------
async def get_telemetry_logs(request: web.Request) -> web.Response:
    """Trả về nhật ký sử dụng API, token count, chi phí và thuật ngữ mới theo từng chương."""
    try:
        log_file = WEB_DIR / "api_usage_log.json"
        logs = []
        if log_file.exists():
            try:
                with open(log_file, "r", encoding="utf-8") as f:
                    logs = json.load(f)
            except Exception:
                logs = []

        active_novel = state.active_novel
        chapter_terms_map = {}

        if active_novel and active_novel.translated_dir.exists():
            for ep, fpath in active_novel.list_translated_chapters():
                try:
                    text = fpath.read_text(encoding="utf-8")
                    matches = re.findall(r'『([^』]+)』', text)
                    clean_matches = []
                    for m in matches:
                        m_str = m.strip()
                        term_badge = f"『{m_str}』"
                        if 2 <= len(m_str) <= 40 and term_badge not in clean_matches:
                            clean_matches.append(term_badge)
                    if clean_matches:
                        chapter_terms_map[ep] = clean_matches
                except Exception:
                    pass

        enriched_logs = []
        total_input = 0
        total_output = 0
        total_cache = 0
        total_cost = 0.0
        total_credits = 0.0
        total_vnd = 0.0
        all_unique_terms = set()

        for item in logs:
            ep = item.get("chapter_ep", 0)
            if not ep and item.get("chapter_title"):
                m = re.search(r'\d+', str(item.get("chapter_title")))
                if m:
                    ep = int(m.group(0))

            terms = chapter_terms_map.get(ep, [])
            for t in terms:
                all_unique_terms.add(t)

            total_input += item.get("input_tokens", 0)
            total_output += item.get("output_tokens", 0)
            total_cache += item.get("cache_tokens", 0)
            total_cost += item.get("cost", 0.0)
            total_credits += item.get("cost_credits", 0.0) or 0.0
            total_vnd += item.get("cost_vnd", 0.0) or 0.0

            item_copy = dict(item)
            item_copy["terms"] = terms
            enriched_logs.append(item_copy)

        return web.json_response({
            "success": True,
            "summary": {
                "total_input": total_input,
                "total_output": total_output,
                "total_cache": total_cache,
                "total_cost": round(total_cost, 5),
                "total_credits": round(total_credits, 4),
                "total_vnd": round(total_vnd),
                "total_requests": len(enriched_logs),
                "total_terms": len(all_unique_terms),
            },
            "logs": enriched_logs
        })
    except Exception as e:
        return web.json_response({"success": False, "error": str(e)}, status=500)

# ----------------- CANON AUDIT API -----------------
async def validate_canon_chapters(request: web.Request) -> web.Response:
    """Kiểm tra lỗi sót tiếng Nhật, lệch ngoặc 『...』 và lỗi Convert trên toàn bộ chương."""
    if not state.active_novel:
        return web.json_response({"success": False, "error": "Chưa chọn bộ truyện"}, status=400)

    report = await asyncio.to_thread(audit_novel_chapters, state.active_novel)
    await state.log(
        f"🔍 Kiểm tra Canon: quét {report['total_chapters']} tập, phát hiện {report['issue_chapters']} tập cần lưu ý.",
        "info" if report["issue_chapters"] == 0 else "warn"
    )
    return web.json_response(report)

# ----------------- HTML APP ROUTE -----------------
async def index_handler(request: web.Request) -> web.Response:
    studio_file = WEB_DIR / "studio.html"
    if studio_file.exists():
        return web.FileResponse(studio_file)
    return web.Response(text="<h1>Novel Studio UI is loading...</h1>", content_type="text/html")

def _is_port_open(host: str, port: int) -> bool:
    import socket
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.settimeout(0.5)
        return s.connect_ex((host, port)) == 0

def launch_desktop_window(url: str) -> None:
    """Mở giao diện Novel Studio ở chế độ cửa sổ Desktop (--app)."""
    edge_1 = r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"
    edge_2 = r"C:\Program Files\Microsoft\Edge\Application\msedge.exe"
    chrome_1 = r"C:\Program Files\Google\Chrome\Application\chrome.exe"
    chrome_2 = os.path.expandvars(r"%LOCALAPPDATA%\Google\Chrome\Application\chrome.exe")

    for b in [edge_1, edge_2, chrome_1, chrome_2]:
        if os.path.exists(b):
            try:
                subprocess.Popen([b, f"--app={url}", "--window-size=1280,840"])
                return
            except Exception:
                pass
    webbrowser.open(url)

async def shutdown_app(request: web.Request) -> web.Response:
    """Tắt server Novel Studio an toàn khi người dùng yêu cầu."""
    async def _stop():
        await asyncio.sleep(0.3)
        os._exit(0)
    asyncio.create_task(_stop())
    return web.json_response({"success": True, "message": "Đang tắt Novel Studio Server..."})

_ACTIVE_SERVER_PORT = 8765

def _is_novel_studio_on_port(host: str, port: int) -> bool:
    """Kiểm tra cổng đang mở có đúng là Novel Studio của workspace này không."""
    import urllib.request
    try:
        req = urllib.request.Request(f"http://{host}:{port}/api/app/identity")
        with urllib.request.urlopen(req, timeout=0.8) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        return (
            isinstance(data, dict)
            and data.get("app") == "novel-studio"
            and os.path.normcase(os.path.abspath(str(data.get("workspace") or "")))
            == os.path.normcase(os.path.abspath(str(WORKSPACE_DIR)))
        )
    except Exception:
        return False

def _resolve_studio_port(host: str = "127.0.0.1", start_port: int = 8765, max_tries: int = 20) -> tuple:
    """Tìm cổng cho Novel Studio: tái sử dụng nếu đúng app đang chạy, hoặc bỏ qua cổng bị app khác chiếm."""
    for candidate in range(start_port, start_port + max_tries):
        if _is_port_open(host, candidate):
            if _is_novel_studio_on_port(host, candidate):
                return candidate, True
            continue
        return candidate, False
    raise RuntimeError(f"Không tìm thấy cổng trống trong dải {start_port}-{start_port + max_tries - 1}")

async def app_identity_handler(request: web.Request) -> web.Response:
    return web.json_response({"app": "novel-studio", "workspace": str(WORKSPACE_DIR)})

async def on_startup(app: web.Application):
    if os.environ.get("NOVEL_STUDIO_NO_BROWSER") == "1":
        return

    async def _launch():
        await asyncio.sleep(0.8)
        launch_desktop_window(f"http://localhost:{_ACTIVE_SERVER_PORT}/studio")

    asyncio.create_task(_launch())

_ALLOWED_ORIGIN_PREFIXES = (
    "http://localhost:8765",
    "http://127.0.0.1:8765",
)

def _is_allowed_local_origin(val: str) -> bool:
    if val.startswith(_ALLOWED_ORIGIN_PREFIXES):
        return True
    active_prefixes = (f"http://localhost:{_ACTIVE_SERVER_PORT}", f"http://127.0.0.1:{_ACTIVE_SERVER_PORT}")
    return val.startswith(active_prefixes)

@web.middleware
async def local_origin_middleware(request: web.Request, handler):
    if request.path.startswith("/api/"):
        origin = request.headers.get("Origin", "").strip()
        referer = request.headers.get("Referer", "").strip()
        if origin and not _is_allowed_local_origin(origin):
            return web.json_response({"success": False, "error": "Forbidden Origin"}, status=403)
        if referer and not _is_allowed_local_origin(referer):
            return web.json_response({"success": False, "error": "Forbidden Referer"}, status=403)
    return await handler(request)

@web.middleware
async def no_cache_middleware(request: web.Request, handler):
    response = await handler(request)
    if request.path.startswith("/web/") or request.path in ["/", "/studio"]:
        response.headers["Cache-Control"] = "no-cache, no-store, must-revalidate"
        response.headers["Pragma"] = "no-cache"
        response.headers["Expires"] = "0"
    return response

def make_app() -> web.Application:
    app = web.Application(middlewares=[local_origin_middleware, no_cache_middleware])
    app.on_startup.append(on_startup)
    app.router.add_get("/", index_handler)
    app.router.add_get("/studio", index_handler)
    app.router.add_get("/api/stream", sse_handler)

    app.router.add_get("/api/novels", get_novels)
    app.router.add_post("/api/novel/select", select_novel)
    app.router.add_post("/api/novel/create", create_novel)
    app.router.add_post("/api/novel/rename", rename_novel)
    app.router.add_post("/api/novel/delete", delete_novel)
    app.router.add_post("/api/novel/upload-translated", upload_translated_chapters)
    app.router.add_get("/api/novel/info", get_novel_info)
    app.router.add_get("/api/novel/raw-files", get_novel_raw_files)
    app.router.add_get("/api/file/read", read_file_preview)

    app.router.add_get("/api/config", get_config)
    app.router.add_post("/api/config", update_config)
    app.router.add_post("/api/config/test", test_config)
    app.router.add_get("/api/models/llmgate", get_llmgate_models)
    app.router.add_get("/api/models/gemini", get_gemini_models)

    app.router.add_post("/api/open/external", open_external)

    app.router.add_get("/api/syosetu/info", syosetu_info)
    app.router.add_post("/api/syosetu/scrape", syosetu_scrape)
    app.router.add_post("/api/translate-title", translate_title_handler)

    app.router.add_post("/api/translate/start", start_translation)
    app.router.add_post("/api/task/stop", stop_task)

    app.router.add_get("/api/chapters/index", get_chapters_index)
    app.router.add_get("/api/chapters/content", get_chapter_content)
    app.router.add_post("/api/chapters/save", save_chapter_content)
    app.router.add_get("/api/editor/history", _editor_history_status)
    app.router.add_post("/api/editor/undo", lambda req: _editor_undo_redo(req, "undo"))
    app.router.add_post("/api/editor/redo", lambda req: _editor_undo_redo(req, "redo"))

    app.router.add_get("/api/glossary", get_glossary)
    app.router.add_get("/api/glossary/history", _glossary_history_status)
    app.router.add_get("/api/glossary/snapshots", get_glossary_snapshots)
    app.router.add_post("/api/glossary/restore_snapshot", restore_glossary_snapshot)
    app.router.add_get("/api/glossary/changelog", get_glossary_changelog)
    app.router.add_post("/api/glossary/undo", lambda req: _glossary_undo_redo(req, "undo"))
    app.router.add_post("/api/glossary/redo", lambda req: _glossary_undo_redo(req, "redo"))
    app.router.add_post("/api/glossary/auto-sync", auto_sync_glossary)
    app.router.add_post("/api/glossary/reorganize", reorganize_glossary_handler)
    app.router.add_get("/api/glossary/scan", scan_glossary_handler)
    app.router.add_post("/api/glossary/repair", repair_glossary_handler)
    app.router.add_get("/api/glossary/export", export_glossary_handler)
    app.router.add_post("/api/glossary/term/add", add_glossary_term)
    app.router.add_post("/api/glossary/term/update", update_glossary_term)
    app.router.add_post("/api/glossary/term/delete", delete_glossary_term)
    app.router.add_post("/api/glossary/review/approve", approve_glossary_review)
    app.router.add_get("/api/glossary/raw-alerts", get_glossary_raw_alerts)
    app.router.add_post("/api/glossary/raw-alerts/dismiss", dismiss_glossary_raw_alert)
    app.router.add_post("/api/glossary/raw-alerts/restore", restore_glossary_raw_alerts)
    app.router.add_get("/api/glossary/raw-alerts/context", get_glossary_raw_alert_context)
    app.router.add_post("/api/glossary/raw-alerts/ai-fill", ai_fill_raw_alert_handler)
    app.router.add_get("/api/glossary/pronouns", get_glossary_pronouns)
    app.router.add_post("/api/glossary/pronouns/save", save_glossary_pronoun_handler)
    app.router.add_post("/api/glossary/pronouns/toggle-lock", toggle_glossary_pronoun_lock_handler)
    app.router.add_post("/api/glossary/pronouns/approve", approve_glossary_pronouns_handler)
    app.router.add_post("/api/glossary/pronouns/delete", delete_glossary_pronoun_handler)
    app.router.add_post("/api/glossary/pronouns/seed", seed_glossary_pronouns_handler)

    app.router.add_get("/api/summaries", get_standalone_summaries_handler)
    app.router.add_post("/api/summaries/run", run_standalone_summaries_handler)
    app.router.add_get("/api/summaries/prompt", get_summarizer_prompt_handler)
    app.router.add_post("/api/summaries/prompt", save_summarizer_prompt_handler)
    app.router.add_delete("/api/summaries/{item_id}", delete_standalone_summary_handler)
    app.router.add_post("/api/summaries/export", export_standalone_summaries_handler)

    app.router.add_post("/api/web/sync", sync_web)
    app.router.add_get("/api/git/status", get_git_status_handler)
    app.router.add_post("/api/git/setup", setup_git_remote_handler)
    app.router.add_post("/api/git/sync", git_sync)

    app.router.add_get("/api/logs/telemetry", get_telemetry_logs)
    app.router.add_get("/api/logs/prompt-files", get_prompt_log_files)
    app.router.add_get("/api/logs/prompt-read", read_prompt_log)
    app.router.add_post("/api/tools/validate-canon", validate_canon_chapters)
    app.router.add_get("/api/app/identity", app_identity_handler)
    app.router.add_post("/api/app/shutdown", shutdown_app)

    # Static routes
    app.router.add_static("/web", WEB_DIR, show_index=False)
    app.router.add_static("/projects", PROJECTS_DIR, show_index=False)

    return app

def _show_error_dialog(title: str, message: str) -> None:
    """Hiển thị hộp thoại lỗi Windows khi chạy ẩn qua pythonw.exe."""
    try:
        import ctypes
        ctypes.windll.user32.MessageBoxW(0, str(message), str(title), 0x10)
    except Exception:
        pass

def _run_server_background(app: web.Application, host: str, port: int, ready_evt) -> None:
    """Chạy aiohttp server trên luồng nền để nhường luồng chính cho pywebview."""
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    runner = web.AppRunner(app)
    loop.run_until_complete(runner.setup())
    site = web.TCPSite(runner, host, port)
    loop.run_until_complete(site.start())
    ready_evt.set()
    try:
        loop.run_forever()
    finally:
        loop.run_until_complete(runner.cleanup())
        loop.close()

if __name__ == "__main__":
    import threading
    import traceback

    host = "127.0.0.1"
    headless = ("--headless" in sys.argv) or (os.environ.get("NOVEL_STUDIO_HEADLESS") == "1")

    try:
        port, already_running = _resolve_studio_port(host, start_port=8765, max_tries=20)
        _ACTIVE_SERVER_PORT = port
        url = f"http://{host}:{port}/studio"
        if already_running:
            print(f"🌟 Novel Studio đang chạy sẵn tại {url} -> Đang mở cửa sổ Desktop...")
            if os.environ.get("NOVEL_STUDIO_NO_BROWSER") != "1":
                launch_desktop_window(f"http://localhost:{port}/studio")
            sys.exit(0)

        try:
            import webview
            has_pywebview = True
        except ImportError:
            has_pywebview = False

        if not headless and has_pywebview:
            os.environ["NOVEL_STUDIO_NO_BROWSER"] = "1"
            app = make_app()
            ready_evt = threading.Event()
            srv_thread = threading.Thread(
                target=_run_server_background,
                args=(app, host, port, ready_evt),
                daemon=True
            )
            srv_thread.start()
            if not ready_evt.wait(timeout=10.0):
                raise RuntimeError("Không thể khởi động máy chủ nội bộ trong 10 giây.")

            print(f"🌟 NOVEL STUDIO DESKTOP (pywebview) đang chạy tại: {url}")
            win = webview.create_window(
                "Novel Studio",
                url,
                width=1320,
                height=860,
                min_size=(1000, 680)
            )

            def _on_window_closing():
                busy_reasons = []
                if state.is_task_running:
                    tname = (state.task_info or {}).get("name") or "Dịch / Cào Raw"
                    busy_reasons.append(tname)
                if _git_sync_lock.locked():
                    busy_reasons.append("Sync Git")
                if _web_sync_lock.locked():
                    busy_reasons.append("Cập Nhật Web")
                if not busy_reasons:
                    return True
                if sys.platform == "win32":
                    try:
                        import ctypes
                        MB_YESNO = 0x00000004
                        MB_ICONWARNING = 0x00000030
                        MB_DEFBUTTON2 = 0x00000100
                        IDYES = 6
                        msg = (
                            f"Đang có tác vụ nền đang chạy ({', '.join(busy_reasons)}).\n"
                            "Nếu thoát ngay bây giờ, tiến trình sẽ bị hủy ngang (bước Auto-Sync & Đăng Web cuối lô sẽ không chạy).\n\n"
                            "Bạn có chắc muốn hủy và đóng Novel Studio không?"
                        )
                        ans = ctypes.windll.user32.MessageBoxW(
                            0, msg, "Novel Studio — Đang chạy tác vụ nền", MB_YESNO | MB_ICONWARNING | MB_DEFBUTTON2
                        )
                        return ans == IDYES
                    except Exception:
                        return True
                return True

            try:
                win.events.closing += _on_window_closing
            except Exception:
                pass
            webview.start()
            os._exit(0)
        else:
            app = make_app()
            print(f"\n=======================================================")
            print(f"🌟 NOVEL STUDIO SERVER (Headless / Fallback Mode)")
            print(f"🚀 Đang chạy tại: http://localhost:{port}/studio")
            print(f"=======================================================\n")
            web.run_app(app, host=host, port=port)
    except Exception as exc:
        err_trace = traceback.format_exc()
        print(f"[FATAL] Lỗi khởi động Novel Studio:\n{err_trace}")
        _show_error_dialog(
            "Lỗi khởi động Novel Studio",
            f"Không thể mở Novel Studio:\n{exc}\n\nXem chi tiết tại:\n{log_dir / 'studio_server.log'}"
        )
        sys.exit(1)
