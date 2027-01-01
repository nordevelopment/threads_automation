from __future__ import annotations

import re

THREADS_MAX_UNITS = 500
_EM_DASH_PATTERN = re.compile(r"\s*\u2014\s*")


def threads_char_cost(ch: str) -> int:
    """Return Meta Threads length cost for a single Unicode code point.

    Meta caps Threads posts and replies at 500 characters and counts emojis
    by their UTF-8 byte length (typically 4 bytes for non-BMP emoji).
    """
    if ord(ch) > 0xFFFF:
        return len(ch.encode("utf-8"))
    return 1


def threads_text_length(text: str) -> int:
    """Calculate Threads API effective length for `text`."""
    return sum(threads_char_cost(ch) for ch in text)


def sanitize_reply_text(raw: str) -> str:
    """Normalize LLM output into clean plain text suitable for Threads."""
    text = raw.strip()
    if len(text) >= 2 and (
        (text[0] == '"' and text[-1] == '"') or (text[0] == "'" and text[-1] == "'")
    ):
        text = text[1:-1].strip()
    # Replace em dashes and typographic quotes that scream AI-generated text.
    text = _EM_DASH_PATTERN.sub(", ", text)
    text = text.replace("\u00ab", '"').replace("\u00bb", '"')
    text = text.replace("\u201c", '"').replace("\u201d", '"')
    # Collapse excessive blank lines while preserving intentional paragraph breaks.
    lines = [line.strip() for line in text.splitlines()]
    collapsed: list[str] = []
    empty_run = 0
    for line in lines:
        if not line:
            empty_run += 1
            if empty_run <= 1 and collapsed:
                collapsed.append("")
        else:
            empty_run = 0
            collapsed.append(line)
    return "\n".join(collapsed).strip()


def truncate_for_threads(text: str, max_units: int = THREADS_MAX_UNITS) -> str:
    """Truncate text cleanly so `threads_text_length(result) <= max_units`."""
    if threads_text_length(text) <= max_units:
        return text

    ellipsis = "..."
    budget = max(0, max_units - threads_text_length(ellipsis))
    chars: list[str] = []
    used = 0
    for ch in text:
        cost = threads_char_cost(ch)
        if used + cost > budget:
            break
        chars.append(ch)
        used += cost

    cut = "".join(chars).rstrip()
    # Prefer cutting at the last whitespace boundary if it keeps at least 60% of the text.
    last_space = cut.rfind(" ")
    if last_space > int(len(cut) * 0.6):
        cut = cut[:last_space].rstrip(" ,;:-")
    return f"{cut}{ellipsis}"
