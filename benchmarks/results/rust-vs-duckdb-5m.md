# CSV join benchmark: streaming-sql-engine (Rust kernels) against DuckDB

- Date: 2026-12-04T22:51:21
- Machine: Intel64 Family 6 Model 140 Stepping 1, GenuineIntel, 4 physical, 8 logical cores, 31.7 GB RAM, Windows-11-10.0.26300-SP0
- Versions: Python 3.14.3, DuckDB 2.0.1, sse_native 0.1.0
- Rows in file A: 5,000,000; runs per engine: 5; each run in a fresh process, input files in the file cache
- Job: read two CSV files, join on `id`, write the result as CSV

## shuffled, matches

A in key order, B shuffled; 96% of A has one match. Input 503 MB. Engines agree on the result: yes (row count and checksum).

| Engine | Median time | Fastest – slowest | Peak memory | Rows out | Time against duckdb |
|---|---|---|---|---|---|
| sse-index | 2.36 s | 1.88 – 5.09 s | 99 MB | 4,800,000 | 0.41x |
| duckdb | 5.70 s | 5.07 – 5.91 s | 1,254 MB | 4,800,000 | 1.00x |
| duckdb-unordered | 5.30 s | 4.74 – 5.89 s | 1,252 MB | 4,800,000 | 0.93x |
| duckdb-typed | 4.98 s | 4.60 – 6.06 s | 931 MB | 4,800,000 | 0.87x |

## both_shuffled, matches

A and B both shuffled; 96% of A has one match. Input 503 MB. Engines agree on the result: yes (row count and checksum).

| Engine | Median time | Fastest – slowest | Peak memory | Rows out | Time against duckdb |
|---|---|---|---|---|---|
| sse-index | 2.08 s | 1.68 – 2.28 s | 97 MB | 4,800,000 | 0.41x |
| duckdb | 5.11 s | 3.93 – 5.91 s | 1,280 MB | 4,800,000 | 1.00x |
| duckdb-unordered | 4.33 s | 4.09 – 4.80 s | 1,297 MB | 4,800,000 | 0.85x |
| duckdb-typed | 4.44 s | 4.13 – 4.59 s | 944 MB | 4,800,000 | 0.87x |

## sorted, matches

A and B both in key order; 96% of A has one match. Input 503 MB. Engines agree on the result: yes (row count and checksum).

| Engine | Median time | Fastest – slowest | Peak memory | Rows out | Time against duckdb |
|---|---|---|---|---|---|
| sse-index | 1.66 s | 1.54 – 2.04 s | 98 MB | 4,800,000 | 0.39x |
| sse-merge | 1.49 s | 1.41 – 1.84 s | 51 MB | 4,800,000 | 0.35x |
| duckdb | 4.24 s | 4.03 – 4.91 s | 1,275 MB | 4,800,000 | 1.00x |
| duckdb-unordered | 4.70 s | 4.19 – 4.73 s | 1,239 MB | 4,800,000 | 1.11x |
| duckdb-typed | 4.12 s | 4.01 – 5.01 s | 974 MB | 4,800,000 | 0.97x |

## wide, matches

like shuffled, with a long text column in each file (about 4x the bytes per row). Input 2,405 MB. Engines agree on the result: yes (row count and checksum).

| Engine | Median time | Fastest – slowest | Peak memory | Rows out | Time against duckdb |
|---|---|---|---|---|---|
| sse-index | 9.62 s | 8.56 – 11.79 s | 106 MB | 4,800,000 | 1.18x |
| duckdb | 8.14 s | 7.67 – 15.59 s | 2,301 MB | 4,800,000 | 1.00x |
| duckdb-unordered | 11.57 s | 7.69 – 15.86 s | 2,461 MB | 4,800,000 | 1.42x |
| duckdb-typed | 7.77 s | 7.60 – 11.28 s | 2,169 MB | 4,800,000 | 0.95x |

## duplicates, matches

B repeats each key about three times; A is unique. Input 503 MB. Engines agree on the result: yes (row count and checksum).

| Engine | Median time | Fastest – slowest | Peak memory | Rows out | Time against duckdb |
|---|---|---|---|---|---|
| sse-index | 1.97 s | 1.66 – 2.64 s | 164 MB | 4,900,000 | 0.42x |
| duckdb | 4.72 s | 4.02 – 6.35 s | 1,305 MB | 4,900,000 | 1.00x |
| duckdb-unordered | 4.44 s | 4.28 – 5.43 s | 1,253 MB | 4,900,000 | 0.94x |
| duckdb-typed | 4.67 s | 3.75 – 5.23 s | 958 MB | 4,900,000 | 0.99x |

## sparse, matches

like shuffled, but only 10% of A has a match. Input 503 MB. Engines agree on the result: yes (row count and checksum).

| Engine | Median time | Fastest – slowest | Peak memory | Rows out | Time against duckdb |
|---|---|---|---|---|---|
| sse-index | 1.02 s | 0.91 – 1.14 s | 82 MB | 500,000 | 0.38x |
| duckdb | 2.67 s | 2.66 – 3.19 s | 1,265 MB | 500,000 | 1.00x |
| duckdb-unordered | 2.84 s | 2.73 – 3.25 s | 1,232 MB | 500,000 | 1.06x |
| duckdb-typed | 2.25 s | 2.02 – 2.77 s | 920 MB | 500,000 | 0.84x |

## Notes

- Peak memory is: peak private bytes.
- sse-index: file index join, any order. sse-merge: merge join, sorted files only.
- duckdb: columns read as text. duckdb-unordered: the same with preserve_insertion_order off. duckdb-typed: DuckDB's own type detection; its output can format numbers differently, so only its row count is compared.
- 'Time against duckdb' is the engine's median divided by the median of the `duckdb` row; below 1 is faster.
