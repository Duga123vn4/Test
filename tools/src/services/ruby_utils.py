# -*- coding: utf-8 -*-
"""
Chuẩn hóa thẻ HTML <ruby> (<rb>, <rt>, <rp>) về định dạng text Syosetu:
- Bỏ qua <rp>
- Lọc dấu nhấn mạnh Bōten (・, ﹅, ヽ, ヾ, ●, ○, •, ◦, ﾞ, ﾟ)
- Xuất {base}《{rt}》 nếu base thuần Kanji, ngược lại xuất ｜{base}《{rt}》
"""
import re
from typing import List, Tuple
from bs4 import NavigableString, Tag

_BOTEN_CHARS = set("・﹅ヽヾ●○•◦ﾞﾟ")
_PURE_KANJI_RE = re.compile(r"^[\u4E00-\u9FAF\u3400-\u4DBF\uF900-\uFAFF々〆ヶ]+$")


def _is_boten_or_empty(rt_text: str) -> bool:
    stripped = (rt_text or "").strip()
    if not stripped:
        return True
    return all(ch in _BOTEN_CHARS or ch.isspace() for ch in stripped)


def _format_ruby_pair(base: str, rt: str) -> str:
    if not base:
        return ""
    rt_clean = (rt or "").strip()
    if _is_boten_or_empty(rt_clean):
        return base
    if _PURE_KANJI_RE.match(base):
        return f"{base}《{rt_clean}》"
    return f"｜{base}《{rt_clean}》"


def _extract_ruby_pairs(ruby: Tag) -> List[Tuple[str, str]]:
    direct_children = list(ruby.children)
    rb_tags = [c for c in direct_children if isinstance(c, Tag) and c.name == "rb"]
    rt_tags = [c for c in direct_children if isinstance(c, Tag) and c.name == "rt"]

    # HTML5 tabular ruby: <ruby><rb>A</rb><rb>B</rb><rt>a</rt><rt>b</rt></ruby>
    if len(rb_tags) >= 2 and len(rb_tags) == len(rt_tags):
        first_rt_idx = next(
            (i for i, c in enumerate(direct_children) if isinstance(c, Tag) and c.name == "rt"),
            len(direct_children),
        )
        last_rb_idx = max(
            i for i, c in enumerate(direct_children) if isinstance(c, Tag) and c.name == "rb"
        )
        if last_rb_idx < first_rt_idx:
            return [(rb.get_text(), rt.get_text()) for rb, rt in zip(rb_tags, rt_tags)]

    pairs: List[Tuple[str, str]] = []
    base_parts: List[str] = []
    for child in direct_children:
        if isinstance(child, Tag):
            name = (child.name or "").lower()
            if name == "rp":
                continue
            if name == "rt":
                pairs.append(("".join(base_parts), child.get_text()))
                base_parts.clear()
            else:
                base_parts.append(child.get_text())
        else:
            base_parts.append(str(child))

    if base_parts:
        pairs.append(("".join(base_parts), ""))
    return pairs


def normalize_ruby_tags(soup_or_element) -> None:
    """Chuyển đổi tại chỗ toàn bộ thẻ <ruby> trong cây BeautifulSoup/Tag sang chuẩn 漢字《ルビ》."""
    if soup_or_element is None or not hasattr(soup_or_element, "find_all"):
        return
    for ruby in list(soup_or_element.find_all("ruby")):
        pairs = _extract_ruby_pairs(ruby)
        formatted = "".join(_format_ruby_pair(base, rt) for base, rt in pairs)
        ruby.replace_with(NavigableString(formatted))
