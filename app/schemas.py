"""Pydantic request models for the prefetch API."""

from __future__ import annotations

from typing import Optional

from pydantic import BaseModel, Field


class SeekRequest(BaseModel):
    block: int = Field(
        ...,
        ge=0,
        description="Target block index (0-based, 4 KiB per block). "
        "May equal block_count to move the pointer to EOF.",
    )


class PauseRequest(BaseModel):
    block: Optional[int] = Field(
        default=None,
        ge=0,
        description="Optional exact block index whose prefetch should be "
        "paused. Omit to pause the next prefetch block read that starts.",
    )


class WaitIdleRequest(BaseModel):
    timeout: float = Field(default=5.0, ge=0.0, le=60.0)
    include_orphans: bool = Field(
        default=False,
        description="Also wait for abandoned out-of-range reads to finish "
        "and have their late results discarded.",
    )
