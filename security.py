# SPDX-License-Identifier: AGPL-3.0-or-later
"""Standalone security helpers for orbitscan-shopify-extension."""

from __future__ import annotations

import os
from pathlib import Path
from typing import List, Optional

from fastapi import HTTPException, UploadFile


def ensure_within_dir(base_dir: Path, target: Path) -> Path:
    resolved_base = base_dir.resolve()
    resolved_target = target.resolve()
    if not resolved_target.is_relative_to(resolved_base):
        raise ValueError("Path escapes allowed directory")
    return resolved_target


def get_max_upload_bytes() -> int:
    raw = os.environ.get("PIPELINE_MAX_UPLOAD_MB", "120").strip()
    try:
        mb = int(raw)
    except ValueError:
        mb = 120
    return max(1, min(2048, mb)) * 1024 * 1024


async def read_upload_limited(upload: UploadFile, max_bytes: Optional[int] = None) -> bytes:
    limit = max_bytes if max_bytes is not None else get_max_upload_bytes()
    chunks: List[bytes] = []
    total = 0
    while True:
        chunk = await upload.read(1024 * 1024)
        if not chunk:
            break
        total += len(chunk)
        if total > limit:
            raise HTTPException(
                status_code=413,
                detail=f"Uploaded file exceeds maximum allowed size ({limit // (1024 * 1024)} MB).",
            )
        chunks.append(chunk)
    return b"".join(chunks)
