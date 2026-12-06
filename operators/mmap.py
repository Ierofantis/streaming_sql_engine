"""
Memory-mapped file join iterator - uses position-based indexes instead of full objects.

This reduces memory by 90-99% compared to storing full row dictionaries.
Inspired by the user's efficient mmap-based approach.
"""

from typing import Dict, List, Set, Optional, Any, Callable
from ..storage.file_index import FilePositionIndex


def _extract_column_from_key(key: str) -> str:
    """Extract column name from a key like 'alias.column'."""
    if "." in key:
        return key.split(".", 1)[1]
    return key


class MmapLookupJoinIterator:
    """
    Memory-efficient join iterator using position-based indexes.
    
    Instead of storing full row dictionaries in memory, stores file positions
    and reads rows on-demand from disk using memory-mapped files.
    
    Memory reduction: 90-99% (only positions stored, not full objects)
    Performance: Similar to in-memory joins (mmap is fast)
    """
    
    def __init__(
        self,
        left_source,
        right_source_fn: Callable,
        left_key: str,
        right_key: str,
        join_type: str,
        right_table: str,
        right_alias: str,
        right_table_filename: Optional[str] = None,
        required_columns: Optional[Set[str]] = None,
        debug: bool = False,
        index_progress: Optional[Callable] = None
    ):
        """
        Args:
            left_source: Iterator of left-side rows
            right_source_fn: Function that returns iterator of right-side rows
            left_key: Join key from left side (e.g., "products.product_id")
            right_key: Join key from right side (e.g., "images.product_id")
            join_type: "INNER" or "LEFT"
            right_table: Name of right table
            right_alias: Alias for right table
            right_table_filename: Optional filename if source is file-based (enables mmap)
            required_columns: Set of column names to include (column pruning)
            debug: Enable debug output
            index_progress: Optional callback(rows_indexed, bytes_done, bytes_total)
                called while the file index is built
        """
        self.left_source = left_source
        self.right_source_fn = right_source_fn
        self.left_key = left_key
        self.right_key = right_key
        self.join_type = join_type
        self.right_table = right_table
        self.right_alias = right_alias or right_table
        self.required_columns = required_columns
        self.debug = debug
        
        # Extract column name from right key
        self.right_table_col = _extract_column_from_key(right_key)
        
        # Position index over the file (CSV, TSV or JSONL) if a filename is provided
        self.mmap_index: Optional[FilePositionIndex] = None
        self.lookup_index: Dict[Any, List[Dict]] = {}

        if right_table_filename:
            try:
                self.mmap_index = FilePositionIndex(
                    right_table_filename,
                    self.right_table_col,
                    debug=debug,
                    progress=index_progress
                )
                if self.debug:
                    print(f"      Using file position index for {right_table} (low memory)")
            except Exception as e:
                if self.debug:
                    print(f"      File index failed: {e}, falling back to in-memory")
                    import traceback
                    traceback.print_exc()
                self.mmap_index = None

        # If mmap not available, build in-memory index
        if self.mmap_index is None:
            if self.debug:
                print(f"      Building in-memory lookup index for {right_table}...")
            self._build_in_memory_index()
        
        # State for join iteration
        self._left_row = None
        self._right_matches = []
        self._match_index = 0
        self._join_count = 0
    
    def _build_in_memory_index(self):
        """Fallback: Build traditional in-memory index."""
        right_table_col = _extract_column_from_key(self.right_key)
        index_size = 0
        
        for row in self.right_source_fn():
            if not row or not isinstance(row, dict):
                continue
            
            # Column pruning
            if self.required_columns:
                row = {k: v for k, v in row.items() if k in self.required_columns}
            
            # Prefix columns with right alias
            prefixed_row = {f"{self.right_alias}.{key}": value for key, value in row.items()}
            
            # Index by join key value
            key_value = row.get(right_table_col)
            if key_value is None:
                continue
            
            if key_value not in self.lookup_index:
                self.lookup_index[key_value] = []
            self.lookup_index[key_value].append(prefixed_row)
            index_size += 1
        
        if self.debug:
            print(f"      In-memory index built: {index_size:,} rows, {len(self.lookup_index):,} unique keys")
    
    def _get_matches(self, key_value: Any) -> List[Dict]:
        """
        Get matching rows for a key value.

        Uses the file index if available, otherwise the in-memory index.
        """
        if self.mmap_index is None:
            return self.lookup_index.get(key_value, [])

        # The join key column is always read, even if it is not in the SELECT list
        required_cols = set(self.required_columns) if self.required_columns else None
        if required_cols is not None:
            required_cols.add(self.right_table_col)

        rows = self.mmap_index.get_rows(key_value, required_columns=required_cols)
        alias = self.right_alias
        return [{f"{alias}.{key}": value for key, value in row.items()} for row in rows]

    def __iter__(self):
        return self
    
    def __next__(self):
        while True:
            # Get next left row if needed
            if self._left_row is None:
                try:
                    self._left_row = next(self.left_source)
                except StopIteration:
                    raise StopIteration
            
            # Get join key value from left row
            try:
                left_key_value = self._get_key_value(self._left_row, self.left_key)
            except KeyError:
                # The key's table had no match in an earlier LEFT JOIN: the key is NULL.
                left_key_value = None
            
            # Skip rows with None join keys
            if left_key_value is None:
                if self.join_type == "INNER":
                    self._left_row = None
                    continue
                else:
                    result = self._left_row.copy()
                    self._left_row = None
                    self._join_count += 1
                    return result
            
            # Get matching right rows
            if self._match_index == 0:
                matches = self._get_matches(left_key_value)
                self._right_matches = [m for m in matches
                                     if m is not None and isinstance(m, dict)]

            # Handle INNER JOIN
            if self.join_type == "INNER":
                if not self._right_matches:
                    self._left_row = None
                    continue
                
                if self._match_index < len(self._right_matches):
                    right_row = self._right_matches[self._match_index]
                    
                    if right_row is None or not isinstance(right_row, dict):
                        self._match_index += 1
                        continue
                    
                    if self._left_row is None or not isinstance(self._left_row, dict):
                        self._left_row = None
                        self._match_index = 0
                        continue
                    
                    left_row_copy = self._left_row.copy()
                    self._match_index += 1
                    
                    if self._match_index >= len(self._right_matches):
                        self._left_row = None
                        self._match_index = 0
                    
                    self._join_count += 1
                    if self.debug and self._join_count % 10000 == 0:
                        print(f"      Mmap join: {self._join_count:,} rows matched")
                    return {**left_row_copy, **right_row}
            
            # Handle LEFT JOIN
            else:
                if not self._right_matches:
                    result = self._left_row.copy()
                    self._left_row = None
                    self._join_count += 1
                    if self.debug and self._join_count % 10000 == 0:
                        print(f"      Mmap join {self._join_count:,} rows (LEFT JOIN with NULLs)")
                    return result
                
                if self._match_index < len(self._right_matches):
                    right_row = self._right_matches[self._match_index]
                    
                    if right_row is None or not isinstance(right_row, dict):
                        self._match_index += 1
                        continue
                    
                    if self._left_row is None or not isinstance(self._left_row, dict):
                        self._left_row = None
                        self._match_index = 0
                        continue
                    
                    left_row_copy = self._left_row.copy()
                    self._match_index += 1
                    
                    if self._match_index >= len(self._right_matches):
                        self._left_row = None
                        self._match_index = 0
                    
                    self._join_count += 1
                    if self.debug and self._join_count % 10000 == 0:
                        print(f"      Mmap join: {self._join_count:,} rows matched")
                    return {**left_row_copy, **right_row}
    
    def _get_key_value(self, row: Dict, key: str):
        """Extract join key value from a row."""
        # Try full key first (e.g., "products.product_id")
        if key in row:
            return row[key]
        # Try column name without prefix (e.g., "product_id")
        column_name = _extract_column_from_key(key)
        if column_name in row:
            return row[column_name]
        raise KeyError(f"Join key {key} (or {column_name}) not found in row")

