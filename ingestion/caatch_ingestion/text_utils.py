"""Bulletproof HTML entity decoding, tag stripping, and display text sanitization.

Handles all real-world edge cases observed in GDELT <PAGE_TITLE>, RSS/Atom feeds,
and scraped news metadata:
- Single, double, and triple-encoded HTML/XML entities (named, decimal, hex, e.g.
  `&#x41B;`, `&amp;#x41B;`, `&amp;nbsp;`, `&quot;`, `&#8211;`).
- Missing semicolons and truncated trailing numeric/named entities (`...&#x4…`).
- CSV double-quoting artifacts from GDELT GKG (`\"\"\"Title\"\" rest\"`, `\"\"word\"\"\"\"\"`).
- Embedded HTML tags (`<span>`, `<sup>`, `<b></b>` without splitting words, `<iframe>`).
- CDATA wrappers (`<![CDATA[...]]>`).
- Invisible Unicode characters (zero-width spaces, soft hyphens, BOMs, control chars)
  and non-breaking space normalization (`\\u00a0` -> ASCII space).
- Truncation strictly AFTER full decoding so multi-byte entity strings never lose
  content or get sliced mid-entity.
"""

import html
import re
import unicodedata

_CDATA_RE = re.compile(r"<!\[CDATA\[(.*?)\]\]>", re.DOTALL)
_SCRIPT_STYLE_IFRAME_RE = re.compile(
    r"<(script|style|iframe|noscript)\b[^>]*>.*?</\1>|<iframe\b[^>]*>.*",
    re.IGNORECASE | re.DOTALL,
)
# Block-level tags become spaces so adjacent text doesn't glue together
_BLOCK_TAG_RE = re.compile(
    r"</?(?:p|div|br|li|ul|ol|tr|td|th|h[1-6]|blockquote|section|article|header|footer)\b[^>]*>",
    re.IGNORECASE,
)
# Inline tags (e.g. <b></b> inside "a<b></b>nd", <span>, <sup>) are removed without adding spaces
_INLINE_TAG_RE = re.compile(r"</?[a-zA-Z][a-zA-Z0-9:_-]*(?:\s+[^<>]*)?/?>")
# Incomplete/truncated HTML tag left at end of string (e.g. `<iframe src="...`)
_TRUNCATED_TAG_RE = re.compile(
    r"<(?:iframe|script|style|span|div|a|img|p)\b[^>]*$", re.IGNORECASE
)

# Dangling / truncated HTML entities at the end of a string (before optional ellipsis)
_TRAILING_TRUNCATED_NUMERIC_ENTITY_RE = re.compile(
    r"&#(?:x[0-9a-fA-F]{0,6}|[0-9]{0,7})?\s*(?=[….]*$)"
)
_TRAILING_TRUNCATED_NAMED_ENTITY_RE = re.compile(
    r"&(?:amp|quot|apos|nbsp|lt|gt|mdash|ndash|hellip|rsquo|lsquo|rdquo|ldquo|[a-zA-Z]{2,10})?(?=(?:…|\.{3})$)"
)
_TRAILING_UNCLOSED_KNOWN_ENTITY_RE = re.compile(
    r"&(?:amp|quot|apos|nbsp|lt|gt|mdash|ndash|hellip|rsquo|lsquo|rdquo|ldquo)$",
    re.IGNORECASE,
)

# Zero-width & invisible formatting characters + ASCII control characters
_INVISIBLE_CHARS_RE = re.compile(
    r"[\u200b-\u200f\u202a-\u202e\u2060-\u2064\u00ad\ufeff\x00-\x08\x0b\x0c\x0e-\x1f\x7f]"
)
# Unicode space variants -> standard ASCII space
_SPACE_VARIANTS_RE = re.compile(r"[\u00a0\u1680\u2000-\u200a\u202f\u205f\u3000]")
_WS_RE = re.compile(r"\s+")
_MULTI_DQUOTE_RE = re.compile(r'"{2,}')


def _unwrap_csv_double_quotes(text: str) -> str:
    """Fix GDELT GKG CSV quote escaping like `\"\"\"Title\"\" rest` or `\"Foo \"\"bar\"\"\"\"\"`."""
    if '""' not in text:
        return text
    out = text
    # Outer CSV wrapper quote: either wrapped at both ends, or triple-quoted start (truncated end)
    if len(out) >= 2 and out.startswith('"') and out.endswith('"'):
        out = out[1:-1]
    elif out.startswith('"""'):
        out = out[1:]
    # Collapse escaped CSV quote runs ("" or """") into a single quote
    out = _MULTI_DQUOTE_RE.sub('"', out)
    return out.strip()


def _unescape_html_fully(text: str, *, max_passes: int = 4) -> str:
    """Iteratively decode HTML/XML entities (handles double/triple encoding)."""
    cur = text
    for _ in range(max_passes):
        nxt = html.unescape(cur)
        if nxt == cur:
            break
        cur = nxt
    return cur


def clean_display_text(raw: str | None, *, max_len: int | None = None) -> str:
    """Decode HTML entities, strip tags/CSV quote artifacts/invisible chars, and normalize text.

    Always decodes BEFORE truncating to `max_len` so multi-byte entity encodings
    (Cyrillic, Polish, Greek, Arabic, CJK, etc.) are never sliced mid-entity.
    """
    if not raw:
        return ""

    text = raw.strip()
    if not text:
        return ""

    # 1. Unwrap CDATA sections and GDELT CSV double-quoting artifacts first
    text = _CDATA_RE.sub(r"\1", text)
    text = _unwrap_csv_double_quotes(text)

    # 2. Strip dangling/truncated HTML entities BEFORE html.unescape() so truncated
    #    prefixes like `&#x4…` or trailing `&amp` aren't decoded into control chars or `&`.
    had_ellipsis = text.endswith(("…", "..."))
    text = _TRAILING_TRUNCATED_NUMERIC_ENTITY_RE.sub("", text)
    text = _TRAILING_TRUNCATED_NAMED_ENTITY_RE.sub("", text)
    text = _TRAILING_UNCLOSED_KNOWN_ENTITY_RE.sub("", text)

    # 3. Iteratively unescape HTML/XML entities BEFORE stripping tags or truncating
    text = _unescape_html_fully(text)

    # 4. Strip script/style/iframe blocks and stray HTML tags (preserving word-internal text)
    text = _SCRIPT_STYLE_IFRAME_RE.sub(" ", text)
    text = _TRUNCATED_TAG_RE.sub(" ", text)
    text = _BLOCK_TAG_RE.sub(" ", text)
    text = _INLINE_TAG_RE.sub("", text)

    # 5. Run one more unescape + trailing truncated-entity cleanup in case nested entities appeared
    text = _TRAILING_TRUNCATED_NUMERIC_ENTITY_RE.sub("", text)
    text = _TRAILING_TRUNCATED_NAMED_ENTITY_RE.sub("", text)
    text = _TRAILING_UNCLOSED_KNOWN_ENTITY_RE.sub("", text)
    text = _unescape_html_fully(text, max_passes=2)
    text = _unwrap_csv_double_quotes(text)

    # 6. Normalize Unicode spaces, remove invisible/control chars, NFC-compose, collapse whitespace
    text = _SPACE_VARIANTS_RE.sub(" ", text)
    text = _INVISIBLE_CHARS_RE.sub("", text)
    text = unicodedata.normalize("NFC", text)
    text = _WS_RE.sub(" ", text).strip()

    # Reject pure punctuation/quote leftovers (e.g. after stripping an entire <iframe>)
    if not any(ch.isalnum() for ch in text):
        return ""

    # Preserve clean ellipsis if truncated upstream and stripping left bare trailing punctuation
    if had_ellipsis and text and not text.endswith(("…", "...")):
        text = text.rstrip(" .") + "…"

    # 8. Truncate ONLY after all decoding & normalization is complete
    if max_len is not None and len(text) > max_len:
        cut = text[: max_len - 1].rstrip()
        # Avoid cutting the last word in half if there's a nearby space
        if " " in cut and len(cut) > max_len // 2:
            word_cut = cut.rsplit(" ", 1)[0].rstrip(" ,;:-")
            if len(word_cut) >= max_len // 2:
                cut = word_cut
        text = cut + "…"

    return text
