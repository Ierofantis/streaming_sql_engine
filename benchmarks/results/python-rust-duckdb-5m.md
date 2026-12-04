# CSV join benchmark: streaming-sql-engine (Rust kernels) against DuckDB

- Date: 2026-12-04T23:16:47
- Machine: Intel64 Family 6 Model 140 Stepping 1, GenuineIntel, 4 physical, 8 logical cores, 31.7 GB RAM, Windows-11-10.0.26300-SP0
- Versions: Python 3.14.3, DuckDB 2.0.1, sse_native 0.1.0
- Rows in file A: 5,000,000; runs per engine: 3; each run in a fresh process, input files in the file cache
- Job: read two CSV files, join on `id`, write the result as CSV

## shuffled, matches

A in key order, B shuffled; 96% of A has one match. Input 503 MB. Engines agree on the result: yes (row count and checksum).

| Engine | Median time | Fastest – slowest | Peak memory | Rows out | Time against duckdb |
|---|---|---|---|---|---|
| py-index | 102.78 s | 102.78 – 102.78 s | 191 MB | 4,800,000 | 25.91x |
| py-memory | 96.61 s | 96.61 – 96.61 s | 4,085 MB | 4,800,000 | 24.35x |
| sse-index | 1.89 s | 1.59 – 2.08 s | 97 MB | 4,800,000 | 0.48x |
| duckdb | 3.97 s | 3.75 – 4.37 s | 1,238 MB | 4,800,000 | 1.00x |

## sorted, matches

A and B both in key order; 96% of A has one match. Input 503 MB. Engines agree on the result: yes (row count and checksum).

| Engine | Median time | Fastest – slowest | Peak memory | Rows out | Time against duckdb |
|---|---|---|---|---|---|
| py-index | 129.23 s | 129.23 – 129.23 s | 194 MB | 4,800,000 | 29.66x |
| py-memory | 133.99 s | 133.99 – 133.99 s | 4,089 MB | 4,800,000 | 30.75x |
| py-merge | 121.91 s | 121.91 – 121.91 s | 68 MB | 4,800,000 | 27.98x |
| sse-index | 1.62 s | 1.39 – 1.63 s | 95 MB | 4,800,000 | 0.37x |
| sse-merge | 1.51 s | 1.36 – 1.57 s | 52 MB | 4,800,000 | 0.35x |
| duckdb | 4.36 s | 4.03 – 4.39 s | 1,208 MB | 4,800,000 | 1.00x |

## Notes

- Peak memory is: peak private bytes.
- sse-index: file index join, any order. sse-merge: merge join, sorted files only.
- py-index, py-memory, py-merge: the engine's pure-Python joins (file index, in-memory hash, merge), one thread, run as the File Compare app runs them; only their row count is compared.
- duckdb: columns read as text. duckdb-unordered: the same with preserve_insertion_order off. duckdb-typed: DuckDB's own type detection; its output can format numbers differently, so only its row count is compared.
- 'Time against duckdb' is the engine's median divided by the median of the `duckdb` row; below 1 is faster.
