from __future__ import annotations

from threads_bot.text_utils import (
    sanitize_reply_text,
    threads_text_length,
    truncate_for_threads,
)


def test_threads_text_length_counts_emojis_by_utf8_bytes() -> None:
    assert threads_text_length("hello") == 5
    assert threads_text_length("привет") == 6
    # Non-BMP emoji is 4 bytes in UTF-8
    assert threads_text_length("🔥") == 4
    assert threads_text_length("hi 🔥") == 7


def test_sanitize_reply_text_strips_quotes_and_em_dash() -> None:
    raw = '"Hello \u2014 great idea!\n\n\nLet us try it."'
    cleaned = sanitize_reply_text(raw)
    assert cleaned == "Hello, great idea!\n\nLet us try it."
    assert "\u2014" not in cleaned


def test_truncate_for_threads_respects_emoji_budget() -> None:
    text = ("word " * 120) + "🔥" * 10
    truncated = truncate_for_threads(text, max_units=500)
    assert threads_text_length(truncated) <= 500
    assert truncated.endswith("...")


def test_truncate_for_threads_leaves_short_text_unchanged() -> None:
    short = "Короткий ответ 👍"
    assert truncate_for_threads(short, max_units=500) == short
