# -*- coding: utf-8 -*-
"""
Quét ngoặc & Ruby chuẩn từ thư mục raw/ để phát hiện thực thể/kỹ năng bị sót
chưa có trong Glossary (chỉ đọc raw/ + đối chiếu glossary/, không sửa terms.md).
"""
import json
import re
import threading
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

from tools.src.core.novel_context import NovelContext
from tools.src.core.safe_io import atomic_write_text

_alerts_lock = threading.RLock()

_JP_CHAR_RE = re.compile(r"[\u3040-\u309F\u30A0-\u30FF\u4E00-\u9FAF\u3400-\u4DBF々〆ヶ]")
_KANJI_CHAR_RE = re.compile(r"[\u4E00-\u9FAF\u3400-\u4DBF\uF900-\uFAFF々〆ヶ]")
_PURE_HIRAGANA_RE = re.compile(r"^[ぁ-ゖー\s]+$")
_HAS_WORD_RE = re.compile(r"[A-Za-z0-9\u3040-\u309F\u30A0-\u30FF\u4E00-\u9FAF\u3400-\u4DBF々〆ヶ]")
_HAS_LETTER_OR_JP_RE = re.compile(r"[A-Za-z\u3040-\u309F\u30A0-\u30FF\u4E00-\u9FAF\u3400-\u4DBF々〆ヶ]")
_SENTENCE_PUNCT_RE = re.compile(r"[。！？.!?、]")
_HTML_TAG_RE = re.compile(
    r"^/?(?:br|hr|p|div|span|ruby|rb|rt|rp|em|strong|b|i|u|s|a|img|h[1-6]|ul|ol|li|table|tr|td|th|font|blockquote|pre|code)(?:\s+.*)?$",
    re.IGNORECASE,
)

_AUTHOR_NOTICE_WORDS = (
    "大事なお願い",
    "お知らせ",
    "宣伝",
    "活動報告",
    "前書き",
    "後書き",
    "次回予告",
    "書籍化",
    "コミカライズ",
    "ブックマーク",
    "感想返し",
    "キャラ紹介",
    "あらすじ",
)

_METADATA_WORDS = (
    "視点",
    "サイド",
    "前編",
    "後編",
    "中編",
    "注",
    "続",
    "完",
    "side",
)

_PARENT_BRACKET_SPECS = [
    ("〈", "〉", re.compile(r"〈([^〉\n]{1,60})〉")),
    ("＜", "＞", re.compile(r"＜([^＞\n]{1,60})＞")),
    ("【", "】", re.compile(r"【([^】\n]{1,60})】")),
    ("〖", "〗", re.compile(r"〖([^〗\n]{1,60})〗")),
    ("〔", "〕", re.compile(r"〔([^〕\n]{1,60})〕")),
    ("［", "］", re.compile(r"［([^］\n]{1,60})］")),
    ("<", ">", re.compile(r"<([^>\n]{1,60})>")),
    ("[", "]", re.compile(r"\[([^\]\n]{1,60})\]")),
]
_KAGI_RUBY_RE = re.compile(r"『([^』\n]*《[^》\n]+》[^』\n]*)』")
_STANDALONE_DOUBLE_ANGLE_RE = re.compile(r"《([^》\n]{1,60})》")
_EXPLICIT_RUBY_PREFIX_RE = re.compile(r"[｜|][^《》\n]{1,20}$")
_RUBY_SPAN_RE = re.compile(r"《([^》\n]+)》")

_EXCLUDED_GLOSSARY_FILES = {
    "events.md",
    "pronouns.md",
    "entity_index.md",
    "style_guide.md",
    "readme.md",
}
_STRIP_OUTER_BRACKETS = "『』「」〈〉＜＞【】〖〗〔〕［］《》"


def _strip_ruby_markers(inner: str) -> Tuple[str, str]:
    """Gỡ ｜, | và các cụm 《...》 bên trong để lấy (clean_core, ruby_hint)."""
    rubies = [r.strip() for r in _RUBY_SPAN_RE.findall(inner) if r.strip()]
    cleaned = _RUBY_SPAN_RE.sub("", inner)
    cleaned = cleaned.replace("｜", "").replace("|", "").strip()
    ruby_hint = ", ".join(dict.fromkeys(rubies))
    return cleaned, ruby_hint


def _is_noise_core(clean_core: str, open_br: str) -> bool:
    if not clean_core:
        return True
    if len(clean_core) > 15:
        return True
    if _SENTENCE_PUNCT_RE.search(clean_core):
        return True
    if not _HAS_LETTER_OR_JP_RE.search(clean_core):
        return True
    if open_br in ("【", "［"):
        if any(w in clean_core for w in _AUTHOR_NOTICE_WORDS):
            return True
    if open_br in ("<", "["):
        if ":" in clean_core or "：" in clean_core:
            return True
        low = clean_core.lower()
        if any(w in low for w in _METADATA_WORDS):
            return True
    return False


def _extract_sample_context(text: str, start: int, end: int) -> str:
    ctx_s = max(0, start - 18)
    ctx_e = min(len(text), end + 22)
    snippet = text[ctx_s:ctx_e].replace("\r", " ").replace("\n", " ").strip()
    if len(snippet) > 55:
        snippet = snippet[:52].rstrip() + "..."
    return snippet


def _split_outside_parens(text: str) -> List[str]:
    parts: List[str] = []
    buf: List[str] = []
    depth = 0
    for ch in text:
        if ch in "(（":
            depth += 1
            buf.append(ch)
        elif ch in ")）":
            depth = max(0, depth - 1)
            buf.append(ch)
        elif ch in "/,;、" and depth == 0:
            seg = "".join(buf).strip()
            if seg:
                parts.append(seg)
            buf.clear()
        else:
            buf.append(ch)
    last = "".join(buf).strip()
    if last:
        parts.append(last)
    return parts


def _add_jp_variants(target: Set[str], raw_val: str) -> None:
    if not raw_val:
        return
    for chunk in _split_outside_parens(raw_val):
        s = chunk.strip()
        if not s:
            continue
        # Giữ cả dạng có ngoặc (vd 〈光〉) lẫn dạng bóc ngoặc
        target.add(s.lower())
        no_paren = re.sub(r"[\(（][^\)）]*[\)）]", "", s).strip()
        if no_paren:
            target.add(no_paren.lower())
            stripped = no_paren.strip(_STRIP_OUTER_BRACKETS).strip()
            if stripped:
                target.add(stripped.lower())
                if "・" in stripped or "･" in stripped:
                    for seg in re.split(r"[・･]", stripped):
                        seg_c = seg.strip()
                        if len(seg_c) >= 2 and _JP_CHAR_RE.search(seg_c):
                            target.add(seg_c.lower())


def load_glossary_jp_keys(project_dir: Path | str) -> Set[str]:
    """Đọc động toàn bộ khóa tên gốc JP hiện có từ các file thực thể trong glossary/."""
    pdir = Path(project_dir)
    gdir = pdir / "glossary" if (pdir / "glossary").is_dir() else pdir
    keys: Set[str] = set()
    if not gdir.exists():
        return keys

    for md in sorted(gdir.glob("*.md")):
        low_name = md.name.lower()
        if low_name in _EXCLUDED_GLOSSARY_FILES and low_name != "entity_index.md":
            continue
        try:
            txt = md.read_text(encoding="utf-8", errors="ignore")
        except Exception:
            continue

        if low_name == "entity_index.md":
            for m in re.finditer(r"^\*\s*\[[^\]]+\]\s*([^\n]+)$", txt, flags=re.M):
                for p in re.findall(r"[\(（]([^\)）]+)[\)）]", m.group(1)):
                    if _JP_CHAR_RE.search(p):
                        _add_jp_variants(keys, p)
            continue

        for line in txt.splitlines():
            st = line.strip()
            if st.startswith("## "):
                for p in re.findall(r"[\(（]([^\)）]+)[\)）]", st):
                    if _JP_CHAR_RE.search(p):
                        _add_jp_variants(keys, p)
            else:
                m_f = re.match(r"^-\s*\*\*([^*:：]+)[:：]\*\*\s*(.+)$", st)
                if m_f:
                    fkey = m_f.group(1).strip().lower()
                    fval = m_f.group(2).strip()
                    if fkey in ("tên_gốc", "tên_gốc_jp", "ten_goc", "bí_danh", "bi_danh"):
                        if _JP_CHAR_RE.search(fval):
                            _add_jp_variants(keys, fval)
    return keys


def extract_raw_bracket_candidates(raw_text: str) -> List[Dict[str, Any]]:
    """Trích xuất toàn bộ ứng viên ngoặc & Ruby từ văn bản raw (không đối chiếu Glossary)."""
    if not raw_text:
        return []

    candidates: List[Dict[str, Any]] = []
    occupied_spans: List[Tuple[int, int]] = []

    # 1. Các cặp ngoặc tiêu chuẩn + <...> / [...]
    for open_br, close_br, pat in _PARENT_BRACKET_SPECS:
        for m in pat.finditer(raw_text):
            inner = m.group(1).strip()
            if open_br in ("<", "["):
                if open_br == "<" and _HTML_TAG_RE.match(inner):
                    continue
                if not _JP_CHAR_RE.search(inner):
                    continue
            occupied_spans.append((m.start(), m.end()))
            clean_core, ruby_hint = _strip_ruby_markers(inner)
            if _is_noise_core(clean_core, open_br):
                continue
            suggested_jp = f"{open_br}{clean_core}{close_br}" if len(clean_core) == 1 else clean_core
            candidates.append({
                "alert_key": suggested_jp,
                "suggested_jp": suggested_jp,
                "clean_core": clean_core,
                "raw_token": m.group(0),
                "open_br": open_br,
                "close_br": close_br,
                "ruby_hint": ruby_hint,
                "sample_context": _extract_sample_context(raw_text, m.start(), m.end()),
            })

    # 2. 『...』 có chứa ít nhất 1 Ruby 《...》
    for m in _KAGI_RUBY_RE.finditer(raw_text):
        occupied_spans.append((m.start(), m.end()))
        inner = m.group(1).strip()
        clean_core, ruby_hint = _strip_ruby_markers(inner)
        if not ruby_hint or _is_noise_core(clean_core, "『"):
            continue
        if len(clean_core) == 1 and _PURE_HIRAGANA_RE.match(ruby_hint):
            continue
        suggested_jp = f"『{clean_core}』" if len(clean_core) == 1 else clean_core
        candidates.append({
            "alert_key": suggested_jp,
            "suggested_jp": suggested_jp,
            "clean_core": clean_core,
            "raw_token": m.group(0),
            "open_br": "『",
            "close_br": "』",
            "ruby_hint": ruby_hint,
            "sample_context": _extract_sample_context(raw_text, m.start(), m.end()),
        })

    # 3. 《...》 đứng độc lập ngoài ngoặc cha
    for m in _STANDALONE_DOUBLE_ANGLE_RE.finditer(raw_text):
        s, e = m.start(), m.end()
        if any(os <= s and e <= oe for os, oe in occupied_spans):
            continue
        inner = m.group(1).strip()
        if not inner or _is_noise_core(inner, "《"):
            continue
        if _PURE_HIRAGANA_RE.match(inner):
            continue
        prefix_window = raw_text[max(0, s - 22):s]
        if _EXPLICIT_RUBY_PREFIX_RE.search(prefix_window):
            continue
        if s > 0 and _KANJI_CHAR_RE.match(raw_text[s - 1]):
            continue
        suggested_jp = f"《{inner}》" if len(inner) == 1 else inner
        candidates.append({
            "alert_key": suggested_jp,
            "suggested_jp": suggested_jp,
            "clean_core": inner,
            "raw_token": m.group(0),
            "open_br": "《",
            "close_br": "》",
            "ruby_hint": "",
            "sample_context": _extract_sample_context(raw_text, s, e),
        })

    return candidates


def detect_untracked_raw_brackets(raw_text: str, project_dir: Path | str) -> List[Dict[str, Any]]:
    """Hàm chỉ đọc: trả về các ứng viên ngoặc/Ruby trong raw_text chưa có trong Glossary."""
    glossary_keys = load_glossary_jp_keys(project_dir)
    out: List[Dict[str, Any]] = []
    for item in extract_raw_bracket_candidates(raw_text):
        if (
            item["clean_core"].lower() in glossary_keys
            or item["suggested_jp"].lower() in glossary_keys
            or item["raw_token"].lower() in glossary_keys
        ):
            continue
        out.append(item)
    return out


def _alerts_cache_path(novel: NovelContext) -> Path:
    return novel.glossary_dir / ".history" / "raw_bracket_alerts.json"


def _load_alerts_cache(novel: NovelContext) -> Dict[str, Any]:
    cache_path = _alerts_cache_path(novel)
    if cache_path.exists():
        try:
            data = json.loads(cache_path.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                chapters = data.get("chapters") if isinstance(data.get("chapters"), dict) else {}
                dismissed = data.get("dismissed") if isinstance(data.get("dismissed"), list) else []
                return {"chapters": chapters, "dismissed": [str(x) for x in dismissed if str(x).strip()]}
        except Exception:
            pass
    return {"chapters": {}, "dismissed": []}


def _save_alerts_cache(novel: NovelContext, cache: Dict[str, Any]) -> None:
    cache_path = _alerts_cache_path(novel)
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    atomic_write_text(cache_path, json.dumps(cache, ensure_ascii=False, indent=2), encoding="utf-8")


def sync_and_get_raw_alerts(novel: NovelContext) -> Dict[str, Any]:
    """
    Đồng bộ cache cảnh báo với các tập đang có trong translated/ & raw/ (qua số tập int)
    và trả về danh sách cảnh báo đã lọc Glossary + dismissed.
    """
    if not novel or not novel.raw_dir.exists():
        return {"alerts": [], "total": 0, "dismissed_count": 0}

    raw_map = dict(novel.list_raw_chapters())
    trans_eps = {ep for ep, _ in novel.list_translated_chapters()}
    valid_eps = sorted(ep for ep in trans_eps if ep in raw_map)

    with _alerts_lock:
        cache = _load_alerts_cache(novel)
        ch_cache: Dict[str, Any] = cache["chapters"]
        dirty = False

        # Loại bỏ tập không còn trong translated/ hoặc raw/
        valid_ep_strs = {str(ep) for ep in valid_eps}
        for k in list(ch_cache.keys()):
            if k not in valid_ep_strs:
                del ch_cache[k]
                dirty = True

        # Quét mới hoặc quét lại nếu mtime thay đổi
        for ep in valid_eps:
            rf = raw_map[ep]
            try:
                mtime = round(rf.stat().st_mtime, 3)
            except OSError:
                continue
            ep_key = str(ep)
            entry = ch_cache.get(ep_key)
            if isinstance(entry, dict) and entry.get("mtime") == mtime and isinstance(entry.get("items"), list):
                continue
            raw_text = rf.read_text(encoding="utf-8", errors="ignore")
            items = extract_raw_bracket_candidates(raw_text)
            ch_cache[ep_key] = {"mtime": mtime, "items": items}
            dirty = True

        if dirty:
            _save_alerts_cache(novel, cache)

        glossary_keys = load_glossary_jp_keys(novel.folder)
        dismissed_list: List[str] = cache.get("dismissed", [])
        dismissed_set = set(dismissed_list)

    grouped: Dict[str, Dict[str, Any]] = {}
    for ep in valid_eps:
        ep_entry = ch_cache.get(str(ep)) or {}
        for it in ep_entry.get("items", []):
            akey = str(it.get("alert_key") or "").strip()
            if not akey or akey in dismissed_set:
                continue
            clean_core = str(it.get("clean_core") or "").strip()
            suggested_jp = str(it.get("suggested_jp") or akey).strip()
            raw_token = str(it.get("raw_token") or akey).strip()
            if (
                clean_core.lower() in glossary_keys
                or suggested_jp.lower() in glossary_keys
                or raw_token.lower() in glossary_keys
            ):
                continue

            if akey not in grouped:
                grouped[akey] = {
                    "alert_key": akey,
                    "suggested_jp": suggested_jp,
                    "clean_core": clean_core,
                    "raw_token": raw_token,
                    "open_br": it.get("open_br", ""),
                    "close_br": it.get("close_br", ""),
                    "ruby_hint": it.get("ruby_hint", ""),
                    "chapters": [ep],
                    "total_count": 1,
                    "sample_context": it.get("sample_context", ""),
                }
            else:
                g = grouped[akey]
                g["total_count"] += 1
                if ep not in g["chapters"]:
                    g["chapters"].append(ep)
                if not g["ruby_hint"] and it.get("ruby_hint"):
                    g["ruby_hint"] = it["ruby_hint"]

    alerts = sorted(grouped.values(), key=lambda x: (-x["total_count"], x["chapters"][0], x["alert_key"]))
    return {
        "alerts": alerts,
        "total": len(alerts),
        "dismissed_count": len(dismissed_set),
    }


def dismiss_raw_alert(novel: NovelContext, alert_key: str) -> Dict[str, Any]:
    key = (alert_key or "").strip()
    if not key:
        return {"success": False, "error": "Thiếu alert_key"}
    with _alerts_lock:
        cache = _load_alerts_cache(novel)
        dismissed = cache.get("dismissed", [])
        if key not in dismissed:
            dismissed.append(key)
            cache["dismissed"] = dismissed
            _save_alerts_cache(novel, cache)
    return {"success": True, "dismissed_count": len(cache.get("dismissed", []))}


def restore_dismissed_raw_alerts(novel: NovelContext) -> Dict[str, Any]:
    with _alerts_lock:
        cache = _load_alerts_cache(novel)
        restored = len(cache.get("dismissed", []))
        cache["dismissed"] = []
        _save_alerts_cache(novel, cache)
    return {"success": True, "restored": restored, "dismissed_count": 0}


def _load_glossary_vi_names(project_dir: Path | str) -> Set[str]:
    """Đọc các tên chuẩn tiếng Việt đã có trong Glossary để lọc khỏi vi_candidates."""
    pdir = Path(project_dir)
    gdir = pdir / "glossary" if (pdir / "glossary").is_dir() else pdir
    names: Set[str] = set()
    if not gdir.exists():
        return names
    for md in sorted(gdir.glob("*.md")):
        if md.name.lower() in _EXCLUDED_GLOSSARY_FILES:
            continue
        try:
            txt = md.read_text(encoding="utf-8", errors="ignore")
        except Exception:
            continue
        for line in txt.splitlines():
            st = line.strip()
            m_f = re.match(r"^-\s*\*\*tên_chuẩn[:：]\*\*\s*(.+)$", st, flags=re.IGNORECASE)
            if m_f:
                val = m_f.group(1).strip().strip(_STRIP_OUTER_BRACKETS).strip()
                if val:
                    names.add(val.lower())
    return names


def get_raw_alert_context(
    novel: NovelContext,
    alert_key: str,
    chapter: Optional[int] = None,
) -> Dict[str, Any]:
    """Trích ngữ cảnh song ngữ (raw/ + translated/) và vi_candidates cho 1 alert_key (0 tốn API)."""
    key = (alert_key or "").strip()
    if not key or not novel or not novel.raw_dir.exists():
        return {"chapter": 0, "chapters": [], "raw_context": "", "vi_context": "", "vi_candidates": []}

    raw_map = dict(novel.list_raw_chapters())
    trans_map = dict(novel.list_translated_chapters())
    alerts_data = sync_and_get_raw_alerts(novel)
    match_alert = next((a for a in alerts_data.get("alerts", []) if a.get("alert_key") == key), None)

    chapters: List[int] = list(match_alert.get("chapters", [])) if match_alert else []
    raw_token = str(match_alert.get("raw_token") or key) if match_alert else key
    clean_core = str(match_alert.get("clean_core") or key.strip(_STRIP_OUTER_BRACKETS)) if match_alert else key.strip(_STRIP_OUTER_BRACKETS)

    if not chapters:
        for ep in sorted(trans_map.keys()):
            if ep in raw_map:
                chapters.append(ep)
    if not chapters:
        return {"chapter": 0, "chapters": [], "raw_context": "", "vi_context": "", "vi_candidates": []}

    target_ep = chapter if (chapter is not None and chapter in raw_map) else chapters[0]
    raw_file = raw_map.get(target_ep)
    if not raw_file or not raw_file.exists():
        return {"chapter": target_ep, "chapters": chapters, "raw_context": "", "vi_context": "", "vi_candidates": []}

    raw_text = raw_file.read_text(encoding="utf-8", errors="ignore")
    raw_lines = raw_text.splitlines()
    match_line_idx = 0
    for idx, ln in enumerate(raw_lines):
        if raw_token in ln or (clean_core and clean_core in ln):
            match_line_idx = idx
            break

    # Trích raw_context rộng (~180-250 ký tự / 2-3 đoạn quanh dòng khớp)
    r_start = max(0, match_line_idx - 2)
    r_end = min(len(raw_lines), match_line_idx + 3)
    raw_slice = [ln.strip() for ln in raw_lines[r_start:r_end] if ln.strip()]
    raw_context = "\n".join(raw_slice)
    if len(raw_context) < 120 and len(raw_lines) > (r_end - r_start):
        r_start2 = max(0, match_line_idx - 4)
        r_end2 = min(len(raw_lines), match_line_idx + 5)
        raw_context = "\n".join(ln.strip() for ln in raw_lines[r_start2:r_end2] if ln.strip())
    if len(raw_context) > 350:
        raw_context = raw_context[:347].rstrip() + "..."

    # Định vị đoạn tương ứng trong translated/ theo tỷ lệ vị trí dòng
    vi_context = ""
    vi_candidates: List[str] = []
    trans_file = trans_map.get(target_ep)
    if trans_file and trans_file.exists():
        trans_text = trans_file.read_text(encoding="utf-8", errors="ignore")
        trans_lines = trans_text.splitlines()
        if trans_lines:
            ratio = match_line_idx / max(1, len(raw_lines) - 1)
            approx_idx = int(round(ratio * max(0, len(trans_lines) - 1)))

            # Ưu tiên dịch tâm về dòng gần nhất có chứa 『...』 hoặc 〈...〉
            center_idx = approx_idx
            best_dist = 999
            s_win = max(0, approx_idx - 8)
            e_win = min(len(trans_lines), approx_idx + 9)
            for ti in range(s_win, e_win):
                if "『" in trans_lines[ti] or "〈" in trans_lines[ti]:
                    dist = abs(ti - approx_idx)
                    if dist < best_dist:
                        best_dist = dist
                        center_idx = ti

            v_start = max(0, center_idx - 4)
            v_end = min(len(trans_lines), center_idx + 5)
            vi_slice = [ln.strip() for ln in trans_lines[v_start:v_end] if ln.strip()]
            vi_context = "\n".join(vi_slice)

            existing_vi = _load_glossary_vi_names(novel.folder)
            seen_cand: Set[str] = set()
            for pat in (r"『([^』\n]{2,30})』", r"〈([^〉\n]{2,30})〉"):
                for cand in re.findall(pat, vi_context):
                    c_clean = cand.strip()
                    low = c_clean.lower()
                    if not c_clean or low in existing_vi or low in seen_cand:
                        continue
                    seen_cand.add(low)
                    vi_candidates.append(c_clean)

    return {
        "chapter": target_ep,
        "chapters": chapters,
        "raw_context": raw_context,
        "vi_context": vi_context,
        "vi_candidates": vi_candidates,
    }
