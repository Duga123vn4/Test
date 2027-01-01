# -*- coding: utf-8 -*-
"""
Dịch vụ Tóm Tắt Chương độc lập (Standalone Chapter Summarizer):
- Cô lập tuyệt đối khỏi glossary/ (không đọc/ghi events.md, arc_summary.md, SnapshotHistory hay _glossary_write_lock).
- Lưu cuốn chiếu (Incremental Save) vào projects/<novel>/standalone_summaries.json qua _summary_write_lock riêng + atomic_write_text.
- Hỗ trợ 3 nguồn (translated, raw, manual), 2 chế độ (single gộp lô theo mốc <<<EP:N>>>, range gộp khoảng), prompt 2 lớp.
"""
import json
import re
import threading
import time
import uuid
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from tools.src.core.novel_context import NovelContext
from tools.src.core.safe_io import atomic_write_text

_summary_write_lock = threading.RLock()

SUMMARY_STYLE_PRESETS: Dict[str, Dict[str, str]] = {
    "concise": {
        "label": "Ngắn gọn",
        "prompt": "Tóm tắt súc tích 3–5 gạch đầu dòng về các sự kiện chính và kết quả nổi bật nhất.",
    },
    "detailed": {
        "label": "Chi tiết",
        "prompt": "Tóm tắt chi tiết theo trình tự diễn biến, nêu rõ nguyên nhân, hành động của từng nhân vật, bước ngoặt và kết thúc.",
    },
    "lore": {
        "label": "Nhân vật & Lore",
        "prompt": "Tập trung vào nhân vật xuất hiện, biến chuyển quan hệ, kỹ năng/ma pháp, vật phẩm, tổ chức và thiết lập thế giới mới tiết lộ.",
    },
}

_EP_MARKER_RE = re.compile(r"<<<\s*EP\s*[:：]\s*(\d+)\s*>>>", re.IGNORECASE)
SUMMARIZER_PROMPT_PATH = Path(__file__).resolve().parents[2] / "prompts" / "summarizer_system.md"

_DEFAULT_SUMMARIZER_SYSTEM_PROMPT = (
    "# Hệ Thống Prompt Tóm Tắt Chương (Novel Studio)\n\n"
    "Bạn là trợ lý tóm tắt Light Novel chính xác tuyệt đối, chuyên phục vụ biên tập viên và dịch giả tiếng Việt.\n\n"
    "## Quy tắc cốt lõi\n"
    "- **Trung thực tuyệt đối:** CHỈ bám sát các sự kiện, lời thoại và thiết lập có thật trong văn bản nguồn. TUYỆT ĐỐI KHÔNG suy diễn, phóng đại hay bịa thêm chi tiết không có trong chương.\n"
    "- **Đi thẳng vào nội dung:** KHÔNG viết lời chào, lời mở đầu, giải thích phương pháp hay lời kết xã giao. Trả về trực tiếp nội dung tóm tắt.\n"
    "- **Ngôn ngữ đầu ra 100% tiếng Việt:**\n"
    "  - Kể cả khi văn bản nguồn là tiếng Nhật (Raw), toàn bộ câu văn tóm tắt **BẮT BUỘC viết 100% bằng tiếng Việt tự nhiên, mạch lạc**.\n"
    "  - TUYỆT ĐỐI KHÔNG viết câu văn bằng tiếng Nhật và KHÔNG chêm lẫn từ tiếng Anh hoặc nhãn kỹ thuật thừa vào câu văn.\n"
    "  - Giữ tên nhân vật, địa danh, kỹ năng, tổ chức nhất quán; khi đọc nguồn Raw tiếng Nhật có thể kèm tên gốc trong ngoặc đơn ở lần xuất hiện đầu tiên, ví dụ: `Hayama Ritsuki (葉山理月)`.\n"
    "- **Trình bày gọn gàng:** Dùng gạch đầu dòng hoặc đoạn văn ngắn rõ ý, tách mạch giữa các tuyến nhân vật / chuyển cảnh nếu trong chương có nhiều góc nhìn.\n\n"
    "## [STYLE:concise] Ngắn gọn\n"
    "Tóm tắt súc tích 3–5 gạch đầu dòng về các sự kiện chính và kết quả nổi bật nhất.\n\n"
    "## [STYLE:detailed] Chi tiết\n"
    "Tóm tắt chi tiết theo trình tự diễn biến, nêu rõ nguyên nhân, hành động của từng nhân vật, bước ngoặt và kết thúc.\n\n"
    "## [STYLE:lore] Nhân vật & Lore\n"
    "Tập trung vào nhân vật xuất hiện, biến chuyển quan hệ, kỹ năng/ma pháp, vật phẩm, tổ chức và thiết lập thế giới mới tiết lộ."
)

_STYLE_SECTION_RE = re.compile(r"^##\s*\[\s*STYLE\s*:\s*([A-Za-z0-9_-]+)\s*\]([^\n]*)$", re.MULTILINE | re.IGNORECASE)
_PAREN_JP_RE = re.compile(r"[\(（][^\)）\n]{1,60}[\)）]")
_JP_KANA_RE = re.compile(r"[\u3040-\u30ff]")
_JP_ALL_RE = re.compile(r"[\u3040-\u30ff\u4e00-\u9fff]")
_LETTER_RE = re.compile(r"[A-Za-zÀ-ỹ\u3040-\u30ff\u4e00-\u9fff]")


def get_default_summarizer_system_prompt() -> str:
    return _DEFAULT_SUMMARIZER_SYSTEM_PROMPT


def load_summarizer_system_prompt(prompt_path: Optional[Path] = None) -> str:
    """Đọc trực tiếp tools/prompts/summarizer_system.md từ đĩa mỗi lần chạy (fallback an toàn nếu thiếu/rỗng)."""
    target = prompt_path or SUMMARIZER_PROMPT_PATH
    try:
        if target.exists():
            txt = target.read_text(encoding="utf-8", errors="ignore").strip()
            if txt:
                return txt
    except Exception:
        pass
    return _DEFAULT_SUMMARIZER_SYSTEM_PROMPT


def parse_summarizer_prompt_file(raw_text: str) -> Tuple[str, Dict[str, Dict[str, str]]]:
    """
    Tách file summarizer_system.md thành:
    - base_system: toàn bộ phần quy tắc chung trước mục `## [STYLE:...]` đầu tiên.
    - styles: dict các phong cách khai báo trong file (cắt riêng từng mục để chỉ gửi đúng 1 mục đang chọn).
    """
    text = (raw_text or "").strip()
    matches = list(_STYLE_SECTION_RE.finditer(text))
    if not matches:
        base = text or _DEFAULT_SUMMARIZER_SYSTEM_PROMPT.split("## [STYLE:", 1)[0].strip()
        return base, {k: dict(v) for k, v in SUMMARY_STYLE_PRESETS.items()}

    base = text[: matches[0].start()].strip()
    if not base:
        base = _DEFAULT_SUMMARIZER_SYSTEM_PROMPT.split("## [STYLE:", 1)[0].strip()

    styles: Dict[str, Dict[str, str]] = {}
    for idx, m in enumerate(matches):
        key = m.group(1).strip().lower()
        if not key or key == "custom":
            continue
        label = m.group(2).strip() or (SUMMARY_STYLE_PRESETS.get(key, {}).get("label") or key)
        start = m.end()
        end = matches[idx + 1].start() if idx + 1 < len(matches) else len(text)
        body = text[start:end].strip()
        if body:
            styles[key] = {"label": label, "prompt": body}

    if not styles:
        styles = {k: dict(v) for k, v in SUMMARY_STYLE_PRESETS.items()}
    return base, styles


def load_summarizer_styles(prompt_path: Optional[Path] = None) -> Dict[str, Dict[str, str]]:
    """Trả về danh sách phong cách động từ summarizer_system.md kèm mục cuối 'custom' (Tùy chỉnh tự do)."""
    _, styles = parse_summarizer_prompt_file(load_summarizer_system_prompt(prompt_path))
    result = {k: dict(v) for k, v in styles.items()}
    result["custom"] = {
        "label": "Tùy chỉnh (Prompt Lớp 2)",
        "prompt": "",
    }
    return result


def save_summarizer_system_prompt(content: str, prompt_path: Optional[Path] = None) -> Dict[str, Any]:
    """Lưu nội dung prompt hệ thống vào tools/prompts/summarizer_system.md bằng atomic_write_text."""
    cleaned = (content or "").strip()
    if not cleaned:
        return {"success": False, "error": "Nội dung prompt không được để trống."}
    target = prompt_path or SUMMARIZER_PROMPT_PATH
    with _summary_write_lock:
        atomic_write_text(target, cleaned + "\n", encoding="utf-8")
    return {"success": True, "content": cleaned, "path": str(target)}


def is_japanese_drift(text: str, threshold: float = 0.25) -> bool:
    """
    Phát hiện đầu ra bị trôi sang tiếng Nhật khi tóm tắt nguồn Raw.
    Bỏ qua chú thích tên gốc đặt trong ngoặc (...) / （...） để không báo nhầm tên riêng JP hợp lệ.
    """
    raw = (text or "").strip()
    if not raw:
        return False
    cleaned = _EP_MARKER_RE.sub("", raw)
    cleaned = _PAREN_JP_RE.sub(" ", cleaned)
    kana_count = len(_JP_KANA_RE.findall(cleaned))
    jp_count = len(_JP_ALL_RE.findall(cleaned))
    letter_count = len(_LETTER_RE.findall(cleaned))
    if kana_count >= 40:
        return True
    if jp_count >= 20 and letter_count > 0 and (jp_count / letter_count) >= threshold:
        return True
    return False


def _summaries_path(novel: NovelContext) -> Path:
    return novel.folder / "standalone_summaries.json"


def load_standalone_summaries(novel: NovelContext) -> List[Dict[str, Any]]:
    """Đọc danh sách tóm tắt từ projects/<novel>/standalone_summaries.json."""
    if not novel:
        return []
    fpath = _summaries_path(novel)
    with _summary_write_lock:
        if not fpath.exists():
            return []
        try:
            data = json.loads(fpath.read_text(encoding="utf-8"))
            if isinstance(data, dict) and isinstance(data.get("items"), list):
                return [it for it in data["items"] if isinstance(it, dict)]
        except Exception:
            return []
    return []


def _save_standalone_summaries_unlocked(novel: NovelContext, items: List[Dict[str, Any]]) -> None:
    fpath = _summaries_path(novel)
    payload = {"items": items}
    atomic_write_text(fpath, json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")


def upsert_summary_items(novel: NovelContext, new_items: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """
    Lưu cuốn chiếu (Incremental Save):
    - mode == 'single': ghi đè nếu trùng (source, ep_start) với id = single_<source>_<ep>.
    - mode in ('range', 'manual'): luôn tạo mục mới (id kèm timestamp).
    """
    if not novel or not new_items:
        return load_standalone_summaries(novel)
    with _summary_write_lock:
        items = load_standalone_summaries(novel)
        for new_it in new_items:
            mode = str(new_it.get("mode") or "single")
            source = str(new_it.get("source") or "translated")
            if mode == "single":
                ep = int(new_it.get("ep_start") or 0)
                item_id = f"single_{source}_{ep}"
                new_it = {**new_it, "id": item_id, "ep_start": ep, "ep_end": ep}
                replaced = False
                for idx, old in enumerate(items):
                    if (
                        old.get("mode") == "single"
                        and old.get("source") == source
                        and int(old.get("ep_start") or -1) == ep
                    ) or old.get("id") == item_id:
                        items[idx] = new_it
                        replaced = True
                        break
                if not replaced:
                    items.insert(0, new_it)
            else:
                if not new_it.get("id"):
                    ts_ms = int(time.time() * 1000)
                    new_it = {**new_it, "id": f"{mode}_{source}_{ts_ms}_{uuid.uuid4().hex[:4]}"}
                items.insert(0, new_it)
        _save_standalone_summaries_unlocked(novel, items)
        return items


def delete_standalone_summary(novel: NovelContext, item_id: str) -> Dict[str, Any]:
    """Xóa 1 mục theo id khỏi standalone_summaries.json."""
    target_id = (item_id or "").strip()
    if not novel or not target_id:
        return {"success": False, "error": "Thiếu item_id"}
    with _summary_write_lock:
        items = load_standalone_summaries(novel)
        before = len(items)
        kept = [it for it in items if str(it.get("id") or "") != target_id]
        if len(kept) == before:
            return {"success": False, "error": f"Không tìm thấy mục '{target_id}'"}
        _save_standalone_summaries_unlocked(novel, kept)
        return {"success": True, "deleted": target_id, "remaining": len(kept)}


def _extract_chapter_title(path: Path, ep: int) -> str:
    try:
        with open(path, "r", encoding="utf-8", errors="ignore") as f:
            for _ in range(5):
                ln = f.readline()
                if not ln:
                    break
                st = ln.strip()
                if st.startswith("#"):
                    t = st.lstrip("#").strip()
                    if t:
                        return t
    except Exception:
        pass
    return f"Tập {ep}"


def collect_chapters_for_range(
    novel: NovelContext,
    source: str,
    ep_start: int,
    ep_end: int,
) -> Tuple[List[Dict[str, Any]], List[int]]:
    """
    Chỉ đọc: lấy danh sách chương hợp lệ trong [ep_start, ep_end] từ translated/ hoặc raw/.
    Trả về (found_chapters, skipped_eps).
    """
    if ep_start > ep_end:
        ep_start, ep_end = ep_end, ep_start
    chap_map = dict(novel.list_raw_chapters() if source == "raw" else novel.list_translated_chapters())
    found: List[Dict[str, Any]] = []
    skipped: List[int] = []
    for ep in range(ep_start, ep_end + 1):
        p = chap_map.get(ep)
        if not p or not p.exists():
            skipped.append(ep)
            continue
        text = p.read_text(encoding="utf-8", errors="ignore").strip()
        if not text:
            skipped.append(ep)
            continue
        found.append({
            "ep": ep,
            "title": _extract_chapter_title(p, ep),
            "text": text,
        })
    return found, skipped


def split_chapters_into_batches(
    chapters: List[Dict[str, Any]],
    batch_size: int = 5,
    max_batch_chars: int = 45000,
) -> List[List[Dict[str, Any]]]:
    """
    Chia danh sách chương thành các lô nhỏ thỏa đồng thời:
    - Tối đa `batch_size` tập mỗi lô.
    - Tổng ký tự văn bản không vượt quá `max_batch_chars` (luôn giữ tối thiểu 1 tập/lô nếu 1 tập đơn lẻ dài hơn ngưỡng).
    Giúp các bộ chương dài (~25-30 KB/tập) không bị nhồi 100KB+ vào 1 request gây chậm hoặc timeout.
    """
    size = max(1, int(batch_size or 1))
    char_limit = max(1000, int(max_batch_chars or 45000))
    batches: List[List[Dict[str, Any]]] = []
    cur_batch: List[Dict[str, Any]] = []
    cur_chars = 0
    for ch in chapters:
        ch_len = len(ch.get("text") or "")
        if cur_batch and (len(cur_batch) >= size or (cur_chars + ch_len) > char_limit):
            batches.append(cur_batch)
            cur_batch = []
            cur_chars = 0
        cur_batch.append(ch)
        cur_chars += ch_len
    if cur_batch:
        batches.append(cur_batch)
    return batches


def build_summary_prompts(
    mode: str,
    source: str,
    style: str,
    custom_prompt: str,
    chapters_payload: List[Dict[str, Any]],
) -> Tuple[str, str]:
    """
    Dựng prompt 2 lớp:
    - Lớp 1 (System): đọc phần quy tắc chung từ tools/prompts/summarizer_system.md + ghép ràng buộc kỹ thuật cứng (<<<EP:N>>> & ép 100% tiếng Việt).
    - Lớp 2 (User): CHỈ cắt đúng đoạn phong cách đang chọn (hoặc bỏ qua preset nếu chọn 'custom') + prompt tùy chỉnh + nội dung nguồn + câu chốt cuối ngữ cảnh.
    """
    base_sys, file_styles = parse_summarizer_prompt_file(load_summarizer_system_prompt())
    tech_rules = []
    if source == "raw":
        tech_rules.append(
            "- RÀNG BUỘC NGÔN NGỮ BẮT BUỘC: Văn bản nguồn là tiếng Nhật (Raw). Toàn bộ câu văn tóm tắt PHẢI viết 100% bằng TIẾNG VIỆT tự nhiên; "
            "TUYỆT ĐỐI KHÔNG viết câu văn tiếng Nhật (chỉ được kèm tên gốc tiếng Nhật trong ngoặc đơn ở lần đầu)."
        )
    if mode == "single":
        tech_rules.append(
            "- ĐỊNH DẠNG BẮT BUỘC: Với MỖI tập được cung cấp, bắt đầu bằng đúng 1 dòng mốc riêng biệt dạng "
            "`<<<EP:N>>>` (thay N bằng đúng số tập), theo sau là nội dung tóm tắt của tập đó. "
            "Tuyệt đối không bỏ sót mốc `<<<EP:N>>>` và không bọc kết quả trong JSON."
        )
    sys_prompt = base_sys if not tech_rules else (base_sys + "\n\n## Ràng buộc kỹ thuật bắt buộc\n" + "\n".join(tech_rules))

    custom_clean = (custom_prompt or "").strip()
    style_key = (style or "concise").strip().lower()
    user_parts: List[str] = []

    if style_key == "custom":
        if custom_clean:
            user_parts.append(f"Yêu cầu tóm tắt (Tùy chỉnh):\n{custom_clean}")
        else:
            user_parts.append("Yêu cầu tóm tắt: Tóm tắt các diễn biến chính của văn bản một cách rõ ràng, trung thực.")
    else:
        preset = (
            file_styles.get(style_key)
            or SUMMARY_STYLE_PRESETS.get(style_key)
            or next(iter(file_styles.values()), SUMMARY_STYLE_PRESETS["concise"])
        )
        user_parts.append(f"Yêu cầu phong cách ({preset['label']}):\n{preset['prompt']}")
        if custom_clean:
            user_parts.append(f"Hướng dẫn bổ sung từ người dùng:\n{custom_clean}")

    if mode == "single":
        ep_list_str = ", ".join(str(c["ep"]) for c in chapters_payload)
        first_ep = chapters_payload[0]["ep"] if chapters_payload else 1
        user_parts.append(f"Hãy tóm tắt từng tập sau ({ep_list_str}) bằng TIẾNG VIỆT, giữ đúng mốc `<<<EP:N>>>` cho mỗi tập:")
        for c in chapters_payload:
            user_parts.append(f"\n=== TẬP {c['ep']}: {c.get('title', '')} ===\n{c['text']}")
        if source == "raw":
            user_parts.append(
                f"[CHỐT NGÔN NGỮ BẮT BUỘC]: Văn bản trên là tiếng Nhật Raw. "
                f"Toàn bộ bản tóm tắt trả về PHẢI viết 100% bằng TIẾNG VIỆT tự nhiên (KHÔNG viết câu văn tiếng Nhật). "
                f"Bắt đầu ngay bằng dòng `<<<EP:{first_ep}>>>` và tóm tắt bằng tiếng Việt cho đủ các tập ({ep_list_str})."
            )
        else:
            user_parts.append(
                f"[ĐỊNH DẠNG BẮT BUỘC]: Bắt đầu ngay bằng dòng `<<<EP:{first_ep}>>>` và giữ đủ mốc `<<<EP:N>>>` cho từng tập ({ep_list_str})."
            )
    elif mode == "range":
        ep_s = chapters_payload[0]["ep"]
        ep_e = chapters_payload[-1]["ep"]
        user_parts.append(
            f"Hãy viết MỘT bản tóm tắt tổng hợp liền mạch bằng TIẾNG VIỆT cho toàn bộ khoảng từ Tập {ep_s} đến Tập {ep_e}:"
        )
        for c in chapters_payload:
            user_parts.append(f"\n=== TẬP {c['ep']}: {c.get('title', '')} ===\n{c['text']}")
        if source == "raw":
            user_parts.append(
                "[CHỐT NGÔN NGỮ BẮT BUỘC]: Văn bản trên là tiếng Nhật Raw. "
                "Toàn bộ bản tóm tắt tổng hợp trả về PHẢI viết 100% bằng TIẾNG VIỆT tự nhiên (TUYỆT ĐỐI KHÔNG viết câu văn tiếng Nhật). "
                "Trả về trực tiếp bản tóm tắt tiếng Việt ngay bây giờ."
            )
    else:
        user_parts.append("Hãy tóm tắt đoạn văn bản sau bằng TIẾNG VIỆT:")
        user_parts.append(chapters_payload[0]["text"] if chapters_payload else "")
        user_parts.append("[CHỐT NGÔN NGỮ]: Trả về trực tiếp bản tóm tắt 100% bằng tiếng Việt.")

    return sys_prompt, "\n\n".join(user_parts)


def parse_batch_summary_output(reply: str, expected_eps: List[int]) -> Tuple[Dict[int, str], List[int]]:
    """
    Tách kết quả AI theo mốc <<<EP:N>>> (an toàn với xuống dòng, ngoặc kép, markdown).
    Trả về (parsed_map: {ep: content}, missing_eps: [ep...]).
    """
    text = (reply or "").strip()
    if not text:
        return {}, list(expected_eps)

    matches = list(_EP_MARKER_RE.finditer(text))
    expected_set = set(expected_eps)
    parsed: Dict[int, str] = {}

    if not matches:
        # Fallback chỉ khi đúng 1 tập và AI quên viết mốc
        if len(expected_eps) == 1:
            return {expected_eps[0]: text}, []
        return {}, list(expected_eps)

    for idx, m in enumerate(matches):
        ep_num = int(m.group(1))
        if ep_num not in expected_set:
            continue
        start = m.end()
        end = matches[idx + 1].start() if idx + 1 < len(matches) else len(text)
        body = text[start:end].strip()
        if body:
            if ep_num in parsed:
                parsed[ep_num] = (parsed[ep_num] + "\n\n" + body).strip()
            else:
                parsed[ep_num] = body

    missing = [ep for ep in expected_eps if ep not in parsed]
    return parsed, missing


def export_summaries_markdown(items: List[Dict[str, Any]], novel_name: str = "") -> str:
    """Xuất danh sách tóm tắt sang định dạng Markdown sạch."""
    lines = [f"# 📖 Tóm Tắt Chương — {novel_name or 'Novel Studio'}", ""]
    src_labels = {"translated": "DỊCH", "raw": "RAW", "manual": "TEXT"}
    for it in items:
        title = it.get("title") or f"Tập {it.get('ep_start', '?')}"
        src = src_labels.get(str(it.get("source") or ""), str(it.get("source") or "").upper())
        model = it.get("model") or ""
        updated = it.get("updated_at") or ""
        lines.append(f"## {title} [{src}]")
        meta_parts = [p for p in (f"Model: `{model}`" if model else "", f"Cập nhật: {updated}" if updated else "") if p]
        if meta_parts:
            lines.append(f"*{' • '.join(meta_parts)}*")
        lines.append("")
        lines.append(str(it.get("content") or "").strip())
        lines.append("\n---\n")
    return "\n".join(lines).strip() + "\n"


def now_str() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")
