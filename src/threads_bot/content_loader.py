from __future__ import annotations

import hashlib
import shutil
from datetime import UTC, datetime
from pathlib import Path

from threads_bot.models import TopicCategory, TopicDraft
from threads_bot.text_utils import sanitize_reply_text, truncate_for_threads

_TOPIC_META_FILE = "_topic.md"
_USED_DIR_NAME = "_used"
_DRAFT_EXTENSIONS = {".md", ".txt"}
_PART_DELIMITER = "---PART---"


def _parse_ready_post(
    raw_content: str,
) -> tuple[bool, list[str], str | None, str | None, str]:
    """Parse optional frontmatter for `ready: true` posts that skip LLM rewriting."""
    lines = raw_content.splitlines()
    if not lines or lines[0].strip() != "---":
        return False, [], None, None, raw_content

    meta: dict[str, str] = {}
    end_idx: int | None = None
    for idx in range(1, len(lines)):
        stripped = lines[idx].strip()
        if stripped == "---":
            end_idx = idx
            break
        if ":" in stripped:
            key, val = stripped.split(":", 1)
            meta[key.strip().lower()] = val.strip()

    if end_idx is None or meta.get("ready", "").lower() not in {"true", "1", "yes"}:
        return False, [], None, None, raw_content

    body = "\n".join(lines[end_idx + 1 :]).strip()
    if not body:
        return False, [], None, None, ""

    raw_parts = [p.strip() for p in body.split(_PART_DELIMITER) if p.strip()]
    parts = [truncate_for_threads(sanitize_reply_text(p)) for p in raw_parts[:3]]
    parts = [p for p in parts if p]
    if not parts:
        return False, [], None, None, ""

    angle = meta.get("angle") or None
    lang_raw = meta.get("language", "").lower()
    language = lang_raw if lang_raw in {"ru", "en"} else None
    return True, parts, angle, language, body


def detect_text_language(text: str) -> str:
    """Detect whether text is primarily Russian (`ru`) or English (`en`)."""
    cyrillic = sum(1 for ch in text if "\u0400" <= ch <= "\u04ff")
    latin = sum(1 for ch in text if ("a" <= ch.lower() <= "z"))
    if cyrillic >= max(3, latin // 2):
        return "ru"
    return "en"


def _parse_topic_meta(
    slug: str,
    meta_path: Path,
) -> tuple[str, str, bool, int, str]:
    """Parse lightweight key: value frontmatter + description from `_topic.md`."""
    name = slug.replace("_", " ").replace("-", " ").title()
    language = "mix"
    enabled = True
    weight = 1
    description_lines: list[str] = []

    if not meta_path.exists():
        return name, language, enabled, weight, ""

    raw_lines = meta_path.read_text(encoding="utf-8").splitlines()
    idx = 0
    # Optional leading --- delimiter
    if raw_lines and raw_lines[0].strip() == "---":
        idx = 1
        while idx < len(raw_lines) and raw_lines[idx].strip() != "---":
            line = raw_lines[idx].strip()
            if ":" in line:
                key, val = line.split(":", 1)
                k = key.strip().lower()
                v = val.strip()
                if k == "name" and v:
                    name = v
                elif k == "language" and v.lower() in {"ru", "en", "mix"}:
                    language = v.lower()
                elif k == "enabled":
                    enabled = v.lower() not in {"false", "0", "no", "off"}
                elif k == "weight" and v.isdigit():
                    weight = max(1, min(10, int(v)))
            idx += 1
        if idx < len(raw_lines) and raw_lines[idx].strip() == "---":
            idx += 1

    description_lines = raw_lines[idx:]
    description = "\n".join(description_lines).strip()
    return name, language, enabled, weight, description


def load_topics(content_dir: Path) -> list[TopicCategory]:
    """Load topic folders and their unused draft files from `content_dir`."""
    if not content_dir.exists():
        return []

    categories: list[TopicCategory] = []
    for child in sorted(content_dir.iterdir(), key=lambda p: p.name.lower()):
        if not child.is_dir():
            continue
        if child.name.startswith(("_", ".")):
            continue

        slug = child.name
        name, language, enabled, weight, description = _parse_topic_meta(
            slug, child / _TOPIC_META_FILE
        )

        drafts: list[TopicDraft] = []
        for file_path in sorted(child.iterdir(), key=lambda p: p.name.lower()):
            if not file_path.is_file():
                continue
            if file_path.name.startswith(("_", ".")):
                continue
            if file_path.suffix.lower() not in _DRAFT_EXTENSIONS:
                continue

            raw_content = file_path.read_text(encoding="utf-8").strip()
            if not raw_content:
                continue

            rel_path = file_path.relative_to(content_dir).as_posix()
            is_ready, ready_parts, ready_angle, ready_language, body_content = _parse_ready_post(
                raw_content
            )
            effective_content = body_content if is_ready else raw_content
            if not effective_content:
                continue
            digest = hashlib.sha256(f"{slug}:{effective_content}".encode()).hexdigest()
            drafts.append(
                TopicDraft(
                    topic_slug=slug,
                    file_path=file_path,
                    relative_path=rel_path,
                    title=file_path.stem.replace("_", " ").replace("-", " "),
                    content=effective_content,
                    content_hash=digest,
                    is_ready=is_ready,
                    ready_parts=ready_parts,
                    ready_angle=ready_angle,
                    ready_language=ready_language,
                )
            )

        categories.append(
            TopicCategory(
                slug=slug,
                name=name,
                language=language,
                enabled=enabled,
                weight=weight,
                description=description,
                drafts=drafts,
            )
        )

    return categories


def archive_draft_file(draft: TopicDraft) -> Path | None:
    """Move a consumed draft file into `<topic_dir>/_used/` so fresh drafts stay visible."""
    if not draft.file_path.exists():
        return None
    used_dir = draft.file_path.parent / _USED_DIR_NAME
    used_dir.mkdir(parents=True, exist_ok=True)
    target = used_dir / draft.file_path.name
    if target.exists():
        stamp = datetime.now(UTC).strftime("%Y%m%d_%H%M%S")
        target = used_dir / f"{draft.file_path.stem}_{stamp}{draft.file_path.suffix}"
    shutil.move(str(draft.file_path), str(target))
    return target
