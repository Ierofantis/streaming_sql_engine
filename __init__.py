"""
Streaming SQL Join Engine

A lightweight SQL execution engine that processes queries row-by-row
without loading full tables into memory.
"""

from .engine import Engine
from .core.files import excel_sheets, excel_to_csv, sort_file

# Protocol helpers for easy source creation
try:
    from .protocol_helpers import (
        add_protocol_support,
        wrap_simple_source,
        create_protocol_source,
        register_file_source,
        register_api_source,
    )
    __all__ = [
        "Engine",
        "sort_file",
        "excel_to_csv",
        "excel_sheets",
        "add_protocol_support",
        "wrap_simple_source",
        "create_protocol_source",
        "register_file_source",
        "register_api_source",
    ]
except ImportError:
    __all__ = ["Engine", "sort_file", "excel_to_csv", "excel_sheets"]

__version__ = "0.4.0"

