"""Local, bounded text embeddings and deterministic test embeddings."""
from __future__ import annotations

import hashlib
import math
import os
import re
from collections.abc import Iterable
from pathlib import Path
from typing import Protocol

from atlas.knowledge import (EMBEDDING_DIMENSIONS, EMBEDDING_MODEL_NAME,
                             EMBEDDING_MODEL_VERSION)

MAX_EMBED_BATCH = 32
MAX_EMBED_TEXT_CHARS = 6000


class Embedder(Protocol):
    model_version: str
    dimensions: int

    def embed(self, texts: list[str]) -> list[list[float]]: ...
    def embed_query(self, text: str) -> list[float]: ...


def validate_vectors(vectors: Iterable[Iterable[float]], *, dimensions: int = EMBEDDING_DIMENSIONS) -> list[list[float]]:
    result: list[list[float]] = []
    for vector in vectors:
        values = [float(value) for value in vector]
        if len(values) != dimensions:
            raise ValueError(f"embedding dimension mismatch: expected {dimensions}, received {len(values)}")
        if any(not math.isfinite(value) for value in values):
            raise ValueError("embedding values must be finite")
        result.append(values)
    return result


class FastEmbedProvider:
    """Lazy CPU ONNX model; first use downloads a small public model to local cache."""
    model_version = EMBEDDING_MODEL_VERSION
    dimensions = EMBEDDING_DIMENSIONS

    def __init__(self, *, cache_dir: str | Path | None = None, threads: int = 2):
        self.cache_dir = Path(cache_dir or os.getenv("ATLAS_EMBEDDING_CACHE", "~/.cache/atlas/embeddings")).expanduser()
        self.threads = max(1, min(threads, 4))
        self._model = None

    def _load(self):
        if self._model is not None:
            return self._model
        try:
            from fastembed import TextEmbedding
        except ImportError as exc:
            raise RuntimeError("install local embedding support with `uv sync --extra knowledge`") from exc
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        self._model = TextEmbedding(model_name=EMBEDDING_MODEL_NAME,
            cache_dir=str(self.cache_dir), threads=self.threads)
        return self._model

    def embed(self, texts: list[str]) -> list[list[float]]:
        if len(texts) > MAX_EMBED_BATCH:
            raise ValueError(f"embedding batch exceeds {MAX_EMBED_BATCH} texts")
        if any(not text.strip() or len(text) > MAX_EMBED_TEXT_CHARS for text in texts):
            raise ValueError(f"embedding text must contain 1..{MAX_EMBED_TEXT_CHARS} characters")
        if not texts:
            return []
        vectors = self._load().passage_embed(texts, batch_size=MAX_EMBED_BATCH)
        return validate_vectors(vectors)

    def embed_query(self, text: str) -> list[float]:
        if not text.strip() or len(text) > MAX_EMBED_TEXT_CHARS:
            raise ValueError(f"query embedding must contain 1..{MAX_EMBED_TEXT_CHARS} characters")
        return validate_vectors(self._load().query_embed([text]))[0]


class DeterministicFakeEmbedder:
    """Hash-token vectors for repeatable tests; not suitable for relevance claims."""
    model_version = "test-hash-token-384-v1"
    dimensions = EMBEDDING_DIMENSIONS

    def embed(self, texts: list[str]) -> list[list[float]]:
        if len(texts) > MAX_EMBED_BATCH:
            raise ValueError(f"embedding batch exceeds {MAX_EMBED_BATCH} texts")
        vectors = []
        for text in texts:
            values = [0.] * self.dimensions
            for token in re.findall(r"[a-z0-9_]+", text.lower()):
                digest = hashlib.sha256(token.encode()).digest()
                index = int.from_bytes(digest[:4], "big") % self.dimensions
                sign = 1. if digest[4] & 1 else -1.
                values[index] += sign
            norm = math.sqrt(sum(value * value for value in values)) or 1.
            vectors.append([value / norm for value in values])
        return validate_vectors(vectors)

    def embed_query(self, text: str) -> list[float]:
        return self.embed([text])[0]
