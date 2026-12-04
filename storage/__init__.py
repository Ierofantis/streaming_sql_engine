"""
Storage and indexing utilities.

This package contains:
- file_index: Compact position index over CSV, TSV and JSONL files
- mmap_index: Earlier JSONL-only position index (kept for compatibility)
"""

from .file_index import FilePositionIndex
from .mmap_index import (
    MmapPositionIndex,
    create_mmap_index_from_source
)

__all__ = [
    "FilePositionIndex",
    "MmapPositionIndex",
    "create_mmap_index_from_source",
]
