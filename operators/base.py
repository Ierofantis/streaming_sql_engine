"""
Iterator operators for the execution pipeline.
"""

from sqlglot import expressions as exp
from ..core.evaluator import evaluate_expression


class ScanIterator:
    """Scans rows from a source function."""
    
    def __init__(
        self,
        source_fn,
        table_name,
        alias,
        required_columns=None,
        debug=False
    ):
        """
        Args:
            source_fn: Function that returns iterator of rows
            table_name: Name of the table
            alias: Table alias
            required_columns: Set of column names to read (None = all columns)
            debug: Enable debug output
        """
        self.source_fn = source_fn
        self.table_name = table_name
        self.alias = alias or table_name
        self.required_columns = required_columns  # Set of column names (without prefix)
        self._iterator = None
        self.debug = debug
        self._row_count = 0
    
    def __iter__(self):
        return self
    
    def __next__(self):
        if self._iterator is None:
            self._iterator = iter(self.source_fn())
            if self.debug:
                if self.required_columns:
                    print(f"      Started reading from {self.table_name} (columns: {len(self.required_columns)})")
                else:
                    print(f"      Started reading from {self.table_name}")
        
        row = next(self._iterator)
        self._row_count += 1
        
        # Column pruning: only include required columns
        if self.required_columns:
            # Filter row to only include required columns
            filtered_row = {k: v for k, v in row.items() if k in self.required_columns}
            row = filtered_row
        
        # Prefix all columns with table alias (optimized: use dict comprehension)
        prefixed_row = {f"{self.alias}.{key}": value for key, value in row.items()}
        
        if self.debug and self._row_count % 10000 == 0:
            print(f"      Scanned {self._row_count:,} rows from {self.table_name}")
        
        return prefixed_row


class FilterIterator:
    """Filters rows based on WHERE expression."""
    
    def __init__(
        self,
        source,
        where_expr,
        debug=False
    ):
        self.source = source
        self.where_expr = where_expr
        self.debug = debug
        self._rows_processed = 0
        self._rows_passed = 0
    
    def __iter__(self):
        return self
    
    def __next__(self):
        while True:
            try:
                row = next(self.source)
            except StopIteration:
                if self.debug and self._rows_processed == 0:
                    print(f"      [DEBUG] FilterIterator: Source iterator is empty (no rows from upstream)")
                raise
            except Exception as e:
                if self.debug:
                    print(f"      [ERROR] FilterIterator: Failed to get row from source: {e}")
                    import traceback
                    traceback.print_exc()
                raise
            
            self._rows_processed += 1
            
            try:
                if self.debug and self._rows_processed <= 3:
                    print(f"      [DEBUG] FilterIterator: Processing row {self._rows_processed}, keys={list(row.keys())[:5]}")
                    print(f"      [DEBUG]   WHERE expression: {self.where_expr}")
                    print(f"      [DEBUG]   WHERE expression type: {type(self.where_expr)}")
                    if hasattr(self.where_expr, 'this'):
                        left = self.where_expr.this
                        print(f"      [DEBUG]   WHERE left side: {left} (type={type(left)})")
                        if hasattr(left, 'name'):
                            print(f"      [DEBUG]     Left column name: {left.name}, table: {getattr(left, 'table', None)}")
                    if hasattr(self.where_expr, 'expression'):
                        right = self.where_expr.expression
                        print(f"      [DEBUG]   WHERE right side: {right} (type={type(right)})")
                        if hasattr(right, 'this'):
                            print(f"      [DEBUG]     Right value: {right.this} (type={type(right.this)})")
                
                result = evaluate_expression(self.where_expr, row)
                
                if self.debug and self._rows_processed <= 3:
                    print(f"      [DEBUG] FilterIterator: Expression result={result} (type={type(result)})")
                    if 'products.checked' in row:
                        print(f"      [DEBUG]   products.checked={row.get('products.checked')} (type={type(row.get('products.checked'))})")
                    elif 'checked' in row:
                        print(f"      [DEBUG]   checked={row.get('checked')} (type={type(row.get('checked'))})")
                
                if result:
                    self._rows_passed += 1
                    if self.debug and self._rows_passed % 10000 == 0:
                        print(f"      Filter: {self._rows_passed:,} passed / {self._rows_processed:,} processed")
                    return row
                # Row filtered out - continue loop
                if self.debug and self._rows_processed <= 5:
                    # Debug first few filtered rows
                    print(f"      [DEBUG] Row filtered out: keys={list(row.keys())[:5]}, expr_result={result}")
            except Exception as e:
                if self.debug:
                    print(f"      [ERROR] Filter evaluation failed: {e}")
                    print(f"      [ERROR]   Row keys: {list(row.keys())[:10]}")
                    import traceback
                    traceback.print_exc()
                # On error, skip row (conservative)
                continue


class ProjectIterator:
    """Applies SELECT projection to rows."""
    
    def __init__(
        self,
        source,
        projections,
        debug=False
    ):
        self.source = source
        self.projections = projections
        self.debug = debug
        self._row_count = 0
        # Resolve output names and column keys once, not on every row
        self._plan = [self._compile(expr) for expr in projections]
    
    @staticmethod
    def _compile(expr):
        """
        Turn a SELECT expression into (output_key, row_key, bare_name, expression).
        
        Plain columns (with or without AS) carry their row keys and no expression,
        so each row costs a dictionary lookup. Anything else is evaluated per row.
        """
        if isinstance(expr, exp.Alias):
            key, inner = expr.alias, expr.this
        elif isinstance(expr, exp.Column):
            key, inner = expr.name, expr
        else:
            return (str(expr), None, None, expr)
        
        if isinstance(inner, exp.Column):
            name = inner.name
            row_key = f"{inner.table}.{name}" if inner.table else name
            return (key, row_key, name, None)
        return (key, None, None, inner)
    
    def __iter__(self):
        return self
    
    def __next__(self):
        row = next(self.source)
        self._row_count += 1
        
        if self.debug and self._row_count % 10000 == 0:
            print(f"     Projected {self._row_count:,} result rows")
        
        result = {}
        for key, row_key, name, expr in self._plan:
            if expr is not None:
                result[key] = evaluate_expression(expr, row)
            elif row_key in row:
                result[key] = row[row_key]
            else:
                # A column absent from the row is NULL: the unmatched side of a LEFT JOIN
                result[key] = row.get(name)
        
        return result


class LookupJoinIterator:
    """
    Performs join by building a lookup index on the right side.
    """
    
    def __init__(
        self,
        left_source,
        right_source_fn,
        left_key,
        right_key,
        join_type,
        right_table,
        right_alias,
        required_columns=None,
        debug=False,
        first_match_only=False
    ):
        self.left_source = left_source
        self.right_source_fn = right_source_fn
        self.left_key = left_key
        self.right_key = right_key
        self.join_type = join_type
        self.right_table = right_table
        self.right_alias = right_alias or right_table
        self.required_columns = required_columns  # Set of column names (for column pruning)
        self.debug = debug
        self.first_match_only = first_match_only  # If True, only return first match per left key
        
        # Build lookup index
        self.lookup_index = {}
        if self.debug:
            if required_columns:
                print(f"      Building lookup index for {right_table} (columns: {len(required_columns)})...")
            else:
                print(f"      Building lookup index for {right_table}...")
            if first_match_only:
                print(f"      ⚡ First-match-only mode: Will deduplicate right side and return only first match per left key")
        self._build_index(deduplicate=first_match_only)
        
        self._left_row = None
        self._right_matches = []
        self._match_index = 0
        self._join_count = 0
    
    def _build_index(self, deduplicate=False):
        """Build lookup index from right side table.
        
        Args:
            deduplicate: If True, only keep first match per key (prevents cartesian products)
        """
        right_table_col = _extract_column_from_key(self.right_key)
        index_size = 0
        duplicate_count = 0
        
        for row in self.right_source_fn():
            # Skip None or invalid rows
            if not row or not isinstance(row, dict):
                continue
            
            # Column pruning: only include required columns
            if self.required_columns:
                row = {k: v for k, v in row.items() if k in self.required_columns}
                
            # Prefix columns with right alias (optimized: use dict comprehension)
            prefixed_row = {f"{self.right_alias}.{key}": value for key, value in row.items()}
            
            # Index by join key value
            key_value = row.get(right_table_col)
            # Skip rows with None join keys (can't join on None)
            if key_value is None:
                continue
            
            if key_value not in self.lookup_index:
                self.lookup_index[key_value] = []
                self.lookup_index[key_value].append(prefixed_row)
                index_size += 1
            else:
                # Key already exists
                if deduplicate:
                    # Skip duplicates - only keep first match
                    duplicate_count += 1
                else:
                    # Keep all matches (normal SQL behavior)
                    self.lookup_index[key_value].append(prefixed_row)
                    index_size += 1
        
        if self.debug:
            print(f"      Index built: {index_size:,} rows, {len(self.lookup_index):,} unique keys")
            if deduplicate and duplicate_count > 0:
                print(f"      ⚠️  Deduplicated: {duplicate_count:,} duplicate keys removed (kept first match only)")
    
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
                # Join key not found in left row, skip this row
                self._left_row = None
                continue
            
            # Skip rows with None join keys (can't join on None)
            if left_key_value is None:
                if self.join_type == "INNER":
                    # INNER JOIN: skip rows with None keys
                    self._left_row = None
                    continue
                else:
                    # LEFT JOIN: yield left row with no match
                    result = self._left_row.copy()
                    self._left_row = None
                    self._join_count += 1
                    return result
            
            # Get matching right rows
            if self._match_index == 0:
                matches = self.lookup_index.get(left_key_value, [])
                # Filter out None or invalid rows
                self._right_matches = [m for m in matches if m is not None and isinstance(m, dict)]
                
                # If first_match_only mode, only take first match
                if self.first_match_only and len(self._right_matches) > 1:
                    self._right_matches = self._right_matches[:1]
            
            # Handle INNER JOIN
            if self.join_type == "INNER":
                if not self._right_matches:
                    # No match, skip this left row
                    self._left_row = None
                    continue
                
                # Yield current match
                if self._match_index < len(self._right_matches):
                    right_row = self._right_matches[self._match_index]
                    
                    # Safety check: skip None or invalid rows
                    if right_row is None or not isinstance(right_row, dict):
                        self._match_index += 1
                        continue
                    
                    # Safety check: ensure left_row is still valid
                    if self._left_row is None or not isinstance(self._left_row, dict):
                        # Left row became invalid, skip to next
                        self._left_row = None
                        self._match_index = 0
                        continue
                    
                    # Store left_row before potentially resetting it
                    left_row_copy = self._left_row.copy()
                    self._match_index += 1
                    
                    # If we've exhausted matches, reset for next left row
                    if self._match_index >= len(self._right_matches):
                        self._left_row = None
                        self._match_index = 0
                    
                    self._join_count += 1
                    if self.debug and self._join_count % 10000 == 0:
                        print(f"      Lookup join: {self._join_count:,} rows matched")
                    return {**left_row_copy, **right_row}
    
            # Handle LEFT JOIN
            else:  # LEFT JOIN
                if not self._right_matches:
                    # No match, yield left row with NULLs
                    result = self._left_row.copy()
                    self._left_row = None
                    self._join_count += 1
                    if self.debug and self._join_count % 10000 == 0:
                        print(f"      Join {self._join_count:,} rows (LEFT JOIN with NULLs)")
                    return result
                
                # Yield current match
                if self._match_index < len(self._right_matches):
                    right_row = self._right_matches[self._match_index]
                    
                    # Safety check: skip None or invalid rows
                    if right_row is None or not isinstance(right_row, dict):
                        self._match_index += 1
                        continue
                    
                    # Safety check: ensure left_row is still valid
                    if self._left_row is None or not isinstance(self._left_row, dict):
                        # Left row became invalid, skip to next
                        self._left_row = None
                        self._match_index = 0
                        continue
                    
                    # Store left_row before potentially resetting it
                    left_row_copy = self._left_row.copy()
                    self._match_index += 1
                    
                    # If we've exhausted matches, reset for next left row
                    if self._match_index >= len(self._right_matches):
                        self._left_row = None
                        self._match_index = 0
                    
                    self._join_count += 1
                    if self.debug and self._join_count % 10000 == 0:
                        print(f"      Lookup join: {self._join_count:,} rows matched")
                    return {**left_row_copy, **right_row}
    
    def _get_key_value(self, row, key):
        """Extract join key value from a row."""
        if key in row:
            return row[key]
        raise KeyError(f"Join key {key} not found in row")
    
    
class MergeJoinIterator:
    """
    Joins two inputs that are both sorted by the join key.

    Holds one left row plus the group of right rows that share the current
    key, so memory does not grow with input size. Repeated keys on either
    side produce every combination.
    """

    def __init__(
        self,
        left_source,
        right_source_fn,
        left_key,
        right_key,
        join_type,
        right_table,
        right_alias,
        debug=False,
        first_match_only=False
    ):
        self.left_source = left_source
        self.right_source_fn = right_source_fn
        self.left_key = left_key
        self.right_key = right_key
        self.join_type = join_type
        self.right_table = right_table
        self.right_alias = right_alias or right_table
        self.debug = debug
        self.first_match_only = first_match_only

        self.right_iterator = iter(self.right_source_fn())
        self._join_count = 0
        self._rows = self._generate()

    def __iter__(self):
        return self

    def __next__(self):
        return next(self._rows)

    def _next_right(self):
        """Next right row with its columns prefixed, or None at the end."""
        try:
            raw_right = next(self.right_iterator)
        except StopIteration:
            return None
        prefix = self.right_alias
        return {f"{prefix}.{key}": value for key, value in raw_right.items()}

    def _generate(self):
        left_key, right_key = self.left_key, self.right_key
        keep_unmatched = self.join_type == "LEFT"
        key_of = self._get_key_value

        right_row = self._next_right()
        group = []          # right rows whose key equals group_key
        group_key = None
        have_group = False
        last_right = None   # the last right key read, to notice an unsorted input

        for left_row in self.left_source:
            key = key_of(left_row, left_key)
            if key is None:
                # NULL matches nothing, as in the other joins.
                if keep_unmatched:
                    yield left_row.copy()
                continue

            if not have_group or key != group_key:
                if have_group and key < group_key:
                    raise ValueError(
                        f"The left side of the merge join on {left_key} is not sorted: "
                        f"'{key}' comes after '{group_key}'. A merge join needs sorted inputs."
                    )
                # Move the right side up to this key and collect its group.
                # A NULL key on the right matches nothing and sorts first.
                group = []
                while right_row is not None:
                    other = key_of(right_row, right_key)
                    if other is not None:
                        if last_right is not None and other < last_right:
                            raise ValueError(
                                f"Table '{self.right_table}' is not sorted by its join column: "
                                f"'{other}' comes after '{last_right}'. A merge join needs sorted inputs."
                            )
                        last_right = other
                        if other == key:
                            group.append(right_row)
                        elif not other < key:
                            break
                    right_row = self._next_right()
                if self.first_match_only:
                    del group[1:]
                group_key = key
                have_group = True

            if group:
                for match in group:
                    self._join_count += 1
                    if self.debug and self._join_count % 10000 == 0:
                        print(f"      Merge join: {self._join_count:,} rows matched")
                    yield {**left_row, **match}
            elif keep_unmatched:
                yield left_row.copy()
            elif right_row is None:
                return  # the right side is finished; nothing further can match

    def _get_key_value(self, row, key):
        """Extract join key value from a row."""
        if key in row:
            return row[key]
        raise KeyError(f"Join key {key} not found in row")


def _extract_column_from_key(key):
    """Extract column name from a key like 'alias.column'."""
    if "." in key:
        return key.split(".", 1)[1]
    return key

