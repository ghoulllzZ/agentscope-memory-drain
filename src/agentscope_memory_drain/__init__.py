# -*- coding: utf-8 -*-
"""Reference implementation for draining AgentScope Mem0 background writes."""
from __future__ import annotations

from .adapter import (
    AsyncMem0ClientProtocol,
    ReferenceMem0Middleware,
    drain_mem0_middleware,
    pending_mem0_writes,
)
from .tracker import BackgroundWriteTracker

__all__ = [
    "AsyncMem0ClientProtocol",
    "BackgroundWriteTracker",
    "ReferenceMem0Middleware",
    "drain_mem0_middleware",
    "pending_mem0_writes",
]
