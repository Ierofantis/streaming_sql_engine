# The Rust join kernels, step by step

This is a guided tour of `native/src/lib.rs`, the Rust extension behind the "in Rust" join strategies of the File Compare app and behind fast SQL queries over CSV files. It explains what the code does, why each piece is there, and how to build, call and change it.

You do not need to know Rust well to follow it. You do need to know what a join is.

**Contents**

1. [What the extension does](#1-what-the-extension-does)
2. [Build it and call it](#2-build-it-and-call-it)
3. [A map of the source file](#3-a-map-of-the-source-file)
4. [Why it is fast before any threads](#4-why-it-is-fast-before-any-threads)
5. [Merge join on one thread](#5-merge-join-on-one-thread)
6. [The hard part: cutting a CSV file safely](#6-the-hard-part-cutting-a-csv-file-safely)
7. [Merge join on all cores](#7-merge-join-on-all-cores)
8. [File index join](#8-file-index-join)
9. [Keeping the output in order](#9-keeping-the-output-in-order)
10. [The Python boundary](#10-the-python-boundary)
11. [Bugs worth knowing about](#11-bugs-worth-knowing-about)
12. [Limits](#12-limits)
13. [Running SQL: `FileQuery`](#13-running-sql-filequery)
14. [Exercises](#14-exercises)

---

## 1. What the extension does

It exposes two functions to Python. Both read two delimited files (CSV or TSV), join them on one key column each, and write the result as a CSV file.

| Function | Input must be | How it works | Memory |
|---|---|---|---|
| `merge_join` | both files sorted by the key, as text | walks both files once, in step | one record per file plus the current group of equal keys |
| `index_join` | any order | indexes one file by key, streams the other against it | about 10 bytes per row of the indexed file |

Both support four questions, called modes:

- `matches`: rows whose key is in both files
- `only_a`: rows of A with no partner in B
- `only_b`: rows of B with no partner in A
- `differ`: matched rows where chosen pairs of columns hold different values

Keys are compared as text after trimming spaces. Rows with an empty key never match anything.

A third entry point, the class `FileQuery`, runs SQL queries over files and returns rows to Python instead of writing a file. It reuses the index and the file-cutting code of the joins and has its own section (13).

---

## 2. Build it and call it

You need the Rust toolchain (`rustup`) and, on Windows, the MSVC build tools.

```bash
pip install maturin
cd native
maturin develop --release
```

`maturin` compiles the crate and installs it into the active Python environment as the module `sse_native`. Always pass `--release`: a debug build is many times slower.

A first call:

```python
import sse_native

result = sse_native.index_join(
    "catalog.csv", "supplier_feed.csv",      # file A, file B
    "ean", "barcode",                        # key column in A, key column in B
    "matches",                               # the question
    "out.csv",                               # where to write
    ["A.ean", "A.price", "B.supplier_price"],            # header of the output
    [("A", "ean"), ("A", "price"), ("B", "supplier_price")],  # what each output column is
    [],                                      # pairs of output slots to compare, for "differ"
)
print(result)   # with the app's 200,000-row demo files:
# {'probe_rows': 200000, 'build_rows': 196000, 'joined': 192000, 'out': 192000,
#  'threads': 8, 'index_bytes': 1960144}
```

`merge_join` takes the same arguments plus `threads` (1 for one thread, 0 for every core) and reports `a_rows`, `b_rows` and, if it had to give up on the parallel path, the reason in `fallback`.

For `differ`, the pairs are positions in the output. With the header above, `[(1, 2)]` means "keep the row when `A.price` and `B.supplier_price` differ".

---

## 3. A map of the source file

Everything lives in one file, in this order:

| Part | Main items | Role |
|---|---|---|
| Shared helpers | `csv_reader`, `key_position`, `record_start`, `values_equal` | reading and comparing |
| Output | `Plan`, `Output` | which columns to write, and writing them |
| Merge, one thread | `Side`, `merge_loop`, `run_sequential` | the streaming merge |
| Cutting files | `Layout` (`scan_quotes`, `align`, `seek_key`, `lower_bound`) | finding record starts from any byte offset |
| Merge, all cores | `run_part`, `run_parallel` | merging ranges on threads |
| Index join | `hash_key`, `KeyIndex`, `build_index`, `Lookup`, `probe_range`, `run_index_join` | the hash index and the probe |
| Ordering | `run_ordered` | threads produce, one thread writes in order |
| SQL queries | `Expr`, `eval`, `python_number`, `QueryPlan`, `Batch`, `FileQuery` | filters, joins and rows for `Engine.query()` |
| Python | `merge_join`, `index_join`, `default_threads` | the functions Python sees |

The dependencies are few on purpose:

- `pyo3`: the bridge to Python
- `csv` and `csv-core`: a correct CSV parser
- `memchr`: very fast search for one byte in a slice
- `memmap2`: memory-mapped files

---

## 4. Why it is fast before any threads

The same job in Python takes about 120 seconds for 5 million rows. One Rust thread takes about 4. Three choices account for most of that, and none of them is parallelism.

**Bytes, not strings.** Records are read as `ByteRecord`: fields are byte slices into one buffer. Nothing is decoded to text, and nothing is turned into a Python object, a dict or a number.

**No allocation per row.** One record buffer per file is reused for every row. The merge keeps a small pool of buffers for groups of equal keys and reuses those too.

**A plan made once.** Before the first row, `Plan::new` turns the requested output columns into positions. Each output column becomes a small tuple:

```rust
/// (from file B, position in that file's record, is the key column)
columns: Vec<(bool, Option<usize>, bool)>
```

Writing a row is then a loop over that list that copies slices. No column name is looked up while rows flow.

One detail to notice: a key column is written **trimmed**. The pure-Python joins do that, and the two must produce the same bytes.

---

## 5. Merge join on one thread

When both files are sorted by the key, a join needs no index at all. Keep one cursor in each file and always advance the one with the smaller key.

`Side` is that cursor. Its `advance` method reads the next record, skips rows with an empty key, and checks that the key did not go down:

```rust
if self.key < previous { return Err("... is not sorted by ...") }
```

That check matters. A merge join over unsorted files does not fail on its own; it silently returns too few rows. Checking every row costs almost nothing and turns a wrong answer into an error.

The loop itself, shortened:

```rust
while !a.done && !b.done {
    match a.key.cmp(&b.key) {
        Ordering::Less => {                       // A's key is not in B
            if only_a { output.row(&a.record, &a.record)?; }
            a.advance()?;
        }
        Ordering::Greater => {                    // B's key is not in A
            if only_b { output.row(&b.record, &b.record)?; }
            b.advance()?;
        }
        Ordering::Equal => {
            // Hold every B record with this key, then pair each A record with them.
            let mut held = 0;
            while !b.done && b.key == group_key {
                std::mem::swap(&mut group[held], &mut b.record);
                held += 1;
                b.advance()?;
            }
            while !a.done && a.key == group_key {
                for record in &group[..held] {
                    output.row(&a.record, record)?;
                }
                a.advance()?;
            }
        }
    }
}
```

The `Equal` branch is where merge joins usually go wrong. If a key appears 2 times in A and 3 times in B, the answer is 6 rows. The code collects all B records with that key first, then pairs every A record with each of them. `std::mem::swap` moves the record into the pool without copying it.

Memory is therefore one record per file plus the largest group of equal keys in B.

---

## 6. The hard part: cutting a CSV file safely

To use several threads, a file has to be cut into pieces that can be processed independently. For a CSV file that is harder than it looks.

A newline does not always end a record. This is one record, not two:

```
1,"first line
second line",10
```

So if a thread jumps to byte 50,000,000 and looks for the next newline, it may land in the middle of a quoted field. A parser that starts there produces garbage.

`Layout` solves this. It memory-maps the file and prepares what is needed to find a true record start near any offset.

### Step 1: scan the quotes once, in parallel

The data is divided into blocks of 64 KB. For each block, `scan_quotes` records two things:

- whether the block contains an odd number of quote characters, which flips the "inside a quoted field" state
- whether every quote in it sits where standard CSV would put it

Blocks are scanned on all threads, because each block can be judged without knowing its neighbours. Then one cheap pass from front to back combines them, giving for every block the answer to: *does this block begin inside a quoted field?*

```rust
for &(any, flips, ok_outside, ok_inside) in &results {
    inside.push(state);      // the state this block starts in
    ...
    state ^= flips;          // an odd number of quotes flips it
}
```

### Step 2: prove that quote parity can be trusted

Counting quotes only tells you the parser's state if the file quotes fields the standard way. Some files do not. A bare quote in the middle of an unquoted field, such as `5" nail`, is ordinary text to a real parser but would flip a naive counter.

So each quote is checked against two rules:

- a quote that **opens** a field must follow a delimiter, a newline or another quote
- a quote that **closes** a field must be followed by a delimiter, a newline or another quote

If every quote passes, parity equals the parser's state and the file can be cut. If one fails, `unsplittable` is set to the reason, and the join reads that file front to back instead. It is slower, and it is still correct.

This is the principle the whole extension follows: the parallel path is only taken when it is provably the same as the sequential one.

### Step 3: find a record start

`align(offset)` returns the first record start at or after an offset.

- No quotes anywhere in the file: search for the next newline with `memchr`. That is the common case and it is nearly free.
- Otherwise: start from the beginning of the 64 KB block, where the state is known, and walk forward over quotes and newlines until a newline is found outside a quoted field.

---

## 7. Merge join on all cores

Cutting one file is not enough for a merge join. The two files must be cut **at the same keys**, so that every range can be merged without looking at any other.

`run_parallel` does it like this:

1. **Pick cut keys.** Walk the larger file in steps of 1 MB. At each step, align to a record start and read the key there. These keys are the pivots.
2. **Find each pivot in both files.** `lower_bound` binary-searches a file for the first record whose key is not below the pivot. It can do that because the file is sorted and `align` can land on a record anywhere.
3. **Merge the ranges.** Range *i* is the bytes between pivot *i-1* and pivot *i* in A, and the same in B. Each worker thread takes the next range, runs the ordinary `merge_loop` on it, and writes into its own memory buffer.
4. **Write in order.** The calling thread writes the buffers to the output file in range order.

Because all records with one key fall into the same range in both files, no group of equal keys is ever split. The result is byte for byte what one thread produces.

### What if the files are not really sorted?

A binary search over an unsorted file returns nonsense. The parallel path defends against that in two ways:

- each range checks order inside itself, exactly as the single-thread merge does
- each range reports its first and last key, and the writer checks that the first key of a range is not below the last key of the previous one

If either check fails, `run_parallel` returns `Parallel::Fallback(reason)`. The caller then runs the single-thread merge from the start, and that reports the exact row where the order breaks:

```rust
Err(Parallel::Fallback(reason)) => {
    fallback = Some(reason);
    threads = 1;
    run_sequential(&job)?
}
```

Files under 8 MB in total skip the parallel path entirely; the setup would cost more than it saves.

---

## 8. File index join

When the files are not sorted, one of them is indexed. The file that is indexed is called the **build** side and the one that is streamed is the **probe** side. B is the build side, except for `only_b`, where the roles swap.

### The index: 8 bytes per slot

A classic hash map from key to row would store every key and every row in memory. For 5 million rows that is gigabytes. This index stores neither.

It is a flat array of 64-bit slots. Each slot packs two things:

```
| 40 bits: byte offset of the record in the file, plus one | 24 bits: tag from the key's hash |
```

```rust
let value = ((offset as u64 + 1) << TAG_BITS) | (hash & TAG_MASK);
```

- The **offset** says where the record begins in the memory-mapped file. It is stored plus one so that zero can mean "free slot".
- The **tag** is 24 bits of the key's hash. It lets a lookup skip almost every slot that belongs to a different key without touching the file.

The array has room for 25% more slots than rows. That is about 10 bytes per row: 47 MB for 4.9 million rows.

The key itself is never stored. When a lookup needs to confirm a match, it reads the record back from the file at that offset and compares the real key. The file is memory-mapped, so that read is a memory access, and the operating system keeps the pages.

### Inserting and looking up

Collisions are handled by linear probing: if a slot is taken, try the next one.

```rust
fn insert(&self, hash: u64, offset: usize) {
    let value = ((offset as u64 + 1) << TAG_BITS) | (hash & TAG_MASK);
    let mut at = self.home(hash);
    loop {
        let slot = &self.slots[at];
        if slot.load(Relaxed) == 0
            && slot.compare_exchange(0, value, Relaxed, Relaxed).is_ok()
        {
            return;
        }
        at += 1;
        if at == self.slots.len() { at = 0; }
    }
}
```

A lookup starts at the same home slot and walks forward until it meets a free slot, collecting the offsets whose tag matches. If a key has several records, the offsets are sorted so that matches come out in the build file's order.

### Filling it from every core without a lock

The slots are `AtomicU64`. `compare_exchange(0, value)` means "write this value only if the slot is still free". If two threads race for the same slot, exactly one wins and the other moves to the next slot. No mutex is needed.

This works because of one property of the job: slots are only ever written once and never removed. The table is filled completely, and only then read.

`build_index` cuts the build file into 4 MB chunks at record starts (section 6 again) and lets every thread take chunks until none are left.

### The hash

```rust
fn hash_key(key: &[u8]) -> u64 {
    // FNV-1a, then a finishing mix so that both ends of the word are usable.
    ...
}
```

FNV-1a is simple and quick for short keys. The extra mixing at the end matters because the table uses the **high** bits to choose the home slot and the **low** bits as the tag. Without mixing, those two would be correlated and the tag would filter poorly.

### Probing

The probe file is cut into 1 MB ranges. Each thread streams a range, hashes each key, asks the index for candidates and reads them back:

```rust
for &offset in &found {
    // A slot only says the hash matched; compare the real key.
    if lookup.read_at(offset) && lookup.key() == key {
        output.row(&record, &lookup.record)?;
    }
}
```

`read_at` has a fast path. If the line contains no quote character, the fields are simply the bytes between delimiters, split with `memchr`. Only a line with quotes goes through the full parser (`csv_core`), which also handles a record that continues past the line.

For `only_a` and `only_b` the logic inverts: the probe row is written when no candidate has the same key.

---

## 9. Keeping the output in order

Both parallel joins promise the same output as one thread, in the same order. Threads finish in any order, so something has to restore it. `run_ordered` is that piece:

```rust
fn run_ordered<P: Send>(
    count: usize,
    threads: usize,
    work: impl Fn(usize) -> P + Sync,            // runs on worker threads
    mut consume: impl FnMut(usize, P) -> Result<(), Failure>,   // runs on the calling thread, in order
) -> Result<(), Failure>
```

How it works:

- An atomic counter hands out the next range number to whichever worker asks.
- A finished result goes into a `BTreeMap` keyed by range number.
- The calling thread takes results out strictly in order (0, 1, 2, …) and writes them.

Two details make it safe for large files.

**A bounded window.** A worker may not start a range more than `threads * 2` ahead of the last one written. Without this, fast workers could finish the whole file into memory while the writer is still at the start. With it, memory stays at a few megabytes per thread whatever the file size.

**Scoped threads.** The workers are started with `std::thread::scope`, which guarantees they finish before the function returns. That is why they can borrow the memory-mapped files and the index directly, with no reference counting and no copies.

---

## 10. The Python boundary

`pyo3` turns a Rust function into a Python one:

```rust
#[pyfunction]
#[pyo3(signature = (path_a, path_b, key_a, key_b, mode, out_path, header, out_columns, pairs,
                    delimiter_a=",", delimiter_b=",", progress=None, sample_rows=40, threads=0))]
fn index_join<'py>(py: Python<'py>, ...) -> PyResult<Bound<'py, PyDict>>
```

Three things are worth knowing.

**Progress is a callback.** About five times a second the join calls `progress(...)` with row and byte counts and a small sample of new output rows. The app uses it to move its bars and fill its table. Sampling is capped (`sample_rows`), so showing progress does not slow the join.

**Only one thread talks to Python.** Worker threads never touch a Python object. Everything that calls back into Python happens on the thread that Python called. This is also why `run_part` receives plain key names and not the `Job` struct: `Job` holds the Python callback, which must not be shared across threads, and the compiler refuses to compile code that tries.

**Errors become exceptions.** The `Failure` enum has two cases: a message from the join, which becomes `ValueError`, and an exception raised inside the progress callback, which is passed through unchanged, so a callback can stop a join by raising. (The app's Stop button does not use this; each run is its own process and Stop ends the process.)

The crate is built with `abi3-py39`, the stable Python ABI. One compiled file works on Python 3.9 and every later version.

---

## 11. Bugs worth knowing about

These came up while building it. Each one is a trap you may meet when changing the code.

**The offset that pointed at `\n`.** The first version of the index join matched almost nothing. The index stores where each record starts, taken from the CSV reader's position before reading the record. After a record that ends in `\r\n`, that position rests on the `\n`, not on the next record. Every stored offset was one byte early, so every read-back began with a stray newline. `record_start` steps over it:

```rust
fn record_start(data: &[u8], position: usize) -> usize
```

**Whitespace in keys.** `only_b` output differed from the Python join for keys with surrounding spaces. Matching trimmed the key but writing did not. Key columns are now written trimmed.

**A quote in the middle of a field.** A value like `5" nail` made the Python reader join two lines into one, because it counted quotes to decide whether a line was complete. The Rust side already refused to cut such files; the Python reader was fixed to agree with the standard parser.

**The file extension that cost a second.** When more than two files are compared, intermediate results are written between steps. Naming them `something.csv.step1` made each one take about a second to close on Windows, against 50 ms with a `.csv` name. The cause is outside the program (most likely a file scanner treating unknown extensions differently). It was found by timing the same call with only the file name changed.

The lesson common to all four: the tests compare the Rust output with the Python output byte for byte, on files that include quotes, embedded newlines, repeated keys and empty keys. Every one of these bugs showed up as a difference in that comparison.

---

## 12. Limits

- **CSV and TSV only.** JSONL and Excel go through the Python joins.
- **One key column per join, compared as text.** No composite keys, no numeric comparison of keys (`007` and `7` are different).
- **Equality joins only.**
- **The indexed file must be under 1 TB**, because an offset has 40 bits.
- **Files larger than memory.** The index join reads matched records back at random positions. While the build file fits in the operating system's file cache this is fast. Beyond that it will hit the disk for many lookups and slow down considerably. This case has not been measured.
- **Wide rows.** On rows of several hundred bytes the index join is slower than DuckDB (see the benchmark in the README).
- **Sorted means sorted as text**, byte by byte. `10` comes before `9`.

---

## 13. Running SQL: `FileQuery`

The two join functions write a file. `FileQuery` is the third thing the extension exposes, and it does something different: it runs the scan, filter and join part of a SQL query and gives the rows back to Python, so `Engine.query()` can return them like any other result.

You rarely call it yourself. The engine does, when every table of a query was registered with `register_file`:

```python
from streaming_sql_engine import Engine

engine = Engine()
engine.register_file("orders", "orders.csv")
engine.register_file("stock", "stock.csv")

rows = engine.query("""
    SELECT o.id, o.sku, s.qty
    FROM orders o JOIN stock s ON o.sku = s.sku
    WHERE o.price > 100 AND s.qty < 5
""")
for row in rows:          # ordinary dictionaries, in the order of orders.csv
    print(row)

print(engine.last_execution)   # "native", "native+python" or "python"
```

### One row's walk through the joins

The first table of the query is streamed, in ranges of 1 MB, on every core. Each later table is indexed by its join key, with the same `KeyIndex` as the file index join.

A row of the first table then walks the joins in order. `QueryPlan::descend` is the whole algorithm:

```rust
fn descend(&self, step: usize, root: &ByteRecord, lookups: &mut [Lookup],
           state: &mut WorkerState, batch: &mut Batch)
```

At step `n` the row has `n + 1` tables in hand. The function:

1. runs the filters that need exactly those tables, and stops if one fails;
2. if there is no join left, writes the output cells into the batch;
3. otherwise looks the join key up in the next table's index, and for every real match calls itself for step `n + 1`;
4. for a LEFT JOIN with no match, calls itself once with the next table marked as missing.

It is a nested loop written as recursion, one level per join. A query with three joins is three levels deep, whatever the number of rows.

**Filters run as early as they can.** `WHERE o.price > 100 AND s.qty < 5` is split at its `AND`s. The first condition needs only `orders`, so it runs at step 0, before any lookup. The second needs `stock`, so it runs at step 1. A row that fails at step 0 never touches the index. This is where most of the speed of a filtered join comes from.

### The same answers as the Python operators

The engine promises that a query returns the same rows in the same order whether Rust or Python runs it. That fixed every detail of the Rust side:

| Rule | Why it is that way |
|---|---|
| Values are text, an empty cell is NULL | this is what `register_file`'s Python reader yields |
| Keys match byte for byte, no trimming | the Python join looks keys up in a dictionary |
| A NULL key matches nothing; under LEFT JOIN the row is kept | the Python join skips `None` keys the same way |
| `price > 100` reads the cell as a number | the Python evaluator calls `int()` or `float()` on text when the other side is a number |
| `'abc' > 100` drops the row | in Python the comparison raises, and the filter drops rows that raise |
| `LIKE` is false for an empty cell, so `NOT LIKE` keeps it | `!=` and `NOT IN` treat an empty cell the same way |
| `s.qty IS NULL` is true for a row with no match | the column is absent from the Python row |

The number rule is the fussy one. `python_number` accepts what Python accepts: surrounding spaces, a sign, underscores between digits (`1_000`), and it treats a cell as a float only if it contains `.`, `e` or `E`, exactly as the evaluator decides. Integers are held in 128 bits.

`Layout` has a flag for the key rule. The file-writing joins trim keys; a query sets `exact`, and `key_of` returns the bytes untouched.

### What Rust leaves to Python

Rust takes what it can express and Python finishes the rest, on the rows Rust returns:

- **A condition it has no form for** (arithmetic such as `o.qty + 1 > 2`) is applied afterwards by the Python filter. The other conditions of the same `WHERE` still run in Rust.
- **A SELECT list with more than plain columns** (`o.price * 2 AS double`) is computed by the Python projection.
- **A query it cannot run at all** uses the Python operators from start to finish: a table registered with `register()`, the same table twice, or a join written with the new table first (`ON s.sku = o.sku`).

`engine.last_execution` says which of the three happened. The translation from SQL to the nested tuples Rust reads is in `core/native.py`; anything it does not recognise raises an internal "unsupported" and lands in the Python list.

### Handing rows to Python

Worker threads must not touch Python objects, so they do not build dictionaries. They pack each range's rows into a `Batch`: all cell bytes end to end, plus where each cell ends and whether it is text, NULL or missing.

```rust
struct Batch {
    cells: Vec<u8>,
    ends: Vec<usize>,
    kinds: Vec<u8>,
    rows: usize,
}
```

`next_batch()` runs on the Python thread. It takes the next finished batch, in file order, and only then creates the dictionaries and strings. The column names are created once and reused as keys for every row. A Python generator on top yields the rows one at a time.

This conversion is the part Rust cannot speed up, and it is why a query that returns every row gains less than one that keeps few (see the benchmark in the README).

While `next_batch()` waits for a worker it releases the interpreter lock (`py.detach`), so other Python threads keep running. Building the indexes does the same.

### Threads that outlive the call

`merge_join` and `index_join` use scoped threads: they start, finish and are gone before the function returns. A query is different. Python asks for one batch, does something with it, and comes back later, so the workers must stay alive between calls.

They are ordinary threads that share the plan through an `Arc`. The bounded window from section 9 is here too: a worker may run at most `threads * 2` ranges ahead of what Python has consumed, then it waits. A query that Python reads slowly does not pile up memory.

When the generator is closed or dropped, `Drop` sets a stop flag, wakes the workers and joins them. The files stay memory-mapped until then. On Windows a mapped file cannot be deleted, so finish or close a query before removing its input.

A worker that panics would leave Python waiting forever for its range. Each range runs inside `catch_unwind`, and a panic is delivered as an error for that range.

### Checking it

The tests run each query twice, with `Engine(use_native=True)` and `Engine(use_native=False)`, and compare the lists. Besides fixed queries there are 400 random ones, built from a pool of awkward values (`01`, ` 2`, `1e1`, `1_0`, `abc`, a 45-digit number):

```bash
python -m pytest test/test_native_query.py -q
```

One known difference: Python's `int()` also accepts digits from other scripts (`٣` is 3). Rust reads such a cell as text.

---

## 14. Exercises

Ideas for changing the code, from easy to hard.

1. **Change the cut size.** `RANGE_BYTES` is 1 MB. Try 256 KB and 8 MB and run `benchmarks/bench_vs_duckdb.py`. What happens to time and to peak memory, and why?
2. **Count collisions.** Add a counter to `KeyIndex::insert` for how many slots it had to skip. How does the average change if the table has 10% spare room instead of 25%?
3. **Report the fallback in the app.** `merge_join` returns the reason it fell back to one thread. Show it in the run's status line.
4. **Composite keys.** Let a key be two columns. The hash and the comparisons must cover both; think about what separator makes `("ab", "c")` differ from `("a", "bc")`.
5. **A smaller tag, a bigger file.** The slot splits 64 bits as 40 + 24. What is the largest file with 44 + 20, and what does a shorter tag cost?
6. **Files larger than memory.** Sort the probe keys by the offset they hit, in batches, so that reads of the build file move forward through the disk. Measure it on a file bigger than your RAM.
7. **BETWEEN in Rust.** Add `BETWEEN` to the Python evaluator first, then to `Expr` (follow how `Expr::Like` is built), and extend the random test so that both agree.

To check any change, run the tests. They compare every Rust strategy with the Python joins on the same files, and every native query with the Python operators:

```bash
python -m pytest test/test_file_compare.py test/test_native_query.py -q
```
