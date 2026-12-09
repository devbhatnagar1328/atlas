"""Bounded Markdown chunker that keeps heading ancestry with every chunk."""
from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass
from uuid import NAMESPACE_URL, UUID, uuid5

from atlas.knowledge import CHUNKER_VERSION

MAX_CHUNK_CHARS = 900
CHUNK_OVERLAP_CHARS = 120
MAX_CHUNKS_PER_DOCUMENT = 2000
_HEADING = re.compile(r"^(#{1,6})\s+(.+?)\s*#*\s*$")
_SECRET = re.compile(r"(?i)\b(api[_-]?key|secret|password|passwd|token|authorization)\b\s*[:=]\s*([^\s,;]+)")


@dataclass(frozen=True)
class Chunk:
    chunk_id: UUID
    chunk_index: int
    content: str
    section_path: tuple[str, ...]
    content_hash: str
    embedding_text: str
    embedding_text_hash: str
    chunker_version: str = CHUNKER_VERSION


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def redact_secrets(text: str) -> str:
    """Remove common inline credential assignments before indexing or logging."""
    return _SECRET.sub(lambda match: f"{match.group(1)}=[REDACTED]", text)


def parse_front_matter(markdown: str) -> tuple[dict[str, str | list[str]], str]:
    """Parse a small safe YAML-like scalar/list header without YAML object tags."""
    lines = markdown.splitlines()
    if not lines or lines[0].strip() != "---":
        return {}, markdown
    end = next((i for i in range(1, len(lines)) if lines[i].strip() == "---"), None)
    if end is None:
        raise ValueError("Markdown front matter has no closing delimiter")
    metadata: dict[str, str | list[str]] = {}
    for line in lines[1:end]:
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        if ":" not in line:
            raise ValueError("front matter entries must be key: value pairs")
        key, value = (part.strip() for part in line.split(":", 1))
        if not re.fullmatch(r"[a-z][a-z0-9_]{0,31}", key):
            raise ValueError("invalid front matter key")
        if value.startswith("[") and value.endswith("]"):
            metadata[key] = [item.strip().strip("\"'") for item in value[1:-1].split(",") if item.strip()]
        else:
            metadata[key] = value.strip("\"'")
    return metadata, "\n".join(lines[end + 1:])


def _safe_units(markdown: str) -> list[tuple[tuple[str, ...], str]]:
    sections: list[str] = []
    units: list[tuple[tuple[str, ...], str]] = []
    paragraph: list[str] = []
    in_fence = False

    def flush() -> None:
        text = redact_secrets(" ".join(part.strip() for part in paragraph if part.strip())).strip()
        if text:
            units.extend((tuple(sections), piece) for piece in _split_long_text(text))
        paragraph.clear()

    for line in markdown.splitlines():
        if len(line) > 20_000:
            raise ValueError("Markdown line exceeds 20,000 characters")
        if line.lstrip().startswith("```") or line.lstrip().startswith("~~~"):
            in_fence = not in_fence
            paragraph.append(line)
            continue
        heading = _HEADING.match(line) if not in_fence else None
        if heading:
            flush()
            level, title = len(heading.group(1)), redact_secrets(heading.group(2).strip())
            sections[:] = sections[:level - 1]
            sections.append(title[:240])
        elif not line.strip() and not in_fence:
            flush()
        else:
            paragraph.append(line)
    flush()
    return units


def _split_long_text(text: str) -> list[str]:
    if len(text) <= MAX_CHUNK_CHARS:
        return [text]
    sentences = re.split(r"(?<=[.!?])\s+", text)
    pieces: list[str] = []
    current = ""
    for sentence in sentences:
        if len(sentence) > MAX_CHUNK_CHARS:
            words = sentence.split()
            fragments: list[str] = []
            fragment = ""
            for word in words:
                candidate = f"{fragment} {word}".strip()
                if len(candidate) > MAX_CHUNK_CHARS and fragment:
                    fragments.append(fragment)
                    fragment = word
                else:
                    fragment = candidate
            if fragment:
                fragments.append(fragment)
            sentence_parts = fragments
        else:
            sentence_parts = [sentence]
        for part in sentence_parts:
            candidate = f"{current} {part}".strip()
            if len(candidate) > MAX_CHUNK_CHARS and current:
                pieces.append(current)
                current = part
            else:
                current = candidate
    if current:
        pieces.append(current)
    return pieces


def chunk_markdown(document_id: UUID, version_id: UUID, markdown: str, *,
                   chunker_version: str = CHUNKER_VERSION) -> list[Chunk]:
    if len(markdown) > 2_000_000:
        raise ValueError("Markdown document exceeds the 2 MB indexing limit")
    metadata, body = parse_front_matter(markdown)
    del metadata  # Metadata is stored on the document version, not repeated in chunks.
    units = _safe_units(body)
    assembled: list[tuple[tuple[str, ...], str]] = []
    current_section: tuple[str, ...] | None = None
    current = ""

    def flush() -> None:
        nonlocal current
        if current.strip() and current_section is not None:
            assembled.append((current_section, current.strip()))
        current = ""

    for section, unit in units:
        candidate = f"{current}\n\n{unit}".strip() if current else unit
        if current and (section != current_section or len(candidate) > MAX_CHUNK_CHARS):
            old = current
            flush()
            if section == current_section:
                overlap = old[-CHUNK_OVERLAP_CHARS:]
                boundary = overlap.find(" ")
                overlap = overlap[boundary + 1:] if boundary >= 0 else overlap
                available = max(0, MAX_CHUNK_CHARS - len(unit) - 2)
                current = overlap[-available:] if available else ""
        current_section = section
        if len(unit) > MAX_CHUNK_CHARS:
            raise AssertionError("long paragraph splitting failed to bound a chunk")
        current = f"{current}\n\n{unit}".strip() if current else unit
    flush()

    if len(assembled) > MAX_CHUNKS_PER_DOCUMENT:
        raise ValueError(f"document exceeds the {MAX_CHUNKS_PER_DOCUMENT}-chunk limit")
    result: list[Chunk] = []
    for index, (section, content) in enumerate(assembled):
        digest = sha256_text(content)
        context = " > ".join(section)
        embedding_text = f"Section: {context}\n{content}" if context else content
        emb_hash = sha256_text(embedding_text)
        chunk_id = uuid5(NAMESPACE_URL,
            f"atlas:knowledge:chunk:{version_id}:{chunker_version}:{index}:{digest}")
        result.append(Chunk(chunk_id, index, content, section, digest,
            embedding_text, emb_hash, chunker_version))
    return result

