# Engine.query() over file tables: Rust extension against Python operators

- Date: 2026-12-05 09:29
- Machine: Intel64 Family 6 Model 140 Stepping 1, GenuineIntel, 4 physical, 8 logical cores, 31.7 GB RAM, Windows-11-10.0.26300-SP0
- Python 3.14.3, sse_native 0.2.0
- Input: 5,000,000 rows per file, 503 MB in total, rows in different order in the two files
- Runs per query: Rust 5, Python 1; median shown
- Every result row reaches Python as a dictionary

| Query | Rows out | Python | Rust | Faster | Python memory | Rust memory |
|---|---:|---:|---:|---:|---:|---:|
| Join, every row returned | 4,800,000 | 63.57 s | 4.42 s | 14x | 2,952 MB | 164 MB |
| Join with a filter on each file | 128,506 | 72.18 s | 1.01 s | 71x | 3,102 MB | 105 MB |
| Rows of A with no match in B | 200,000 | 53.04 s | 1.27 s | 42x | 2,055 MB | 106 MB |
| One file, filter only | 2,349,377 | 39.74 s | 1.68 s | 24x | 55 MB | 79 MB |

## Queries

- **Join, every row returned**: `SELECT a.id, a.name, a.price, b.price AS cost, b.qty FROM a JOIN b ON a.id = b.id`
- **Join with a filter on each file**: `SELECT a.id, a.name, b.qty, b.supplier FROM a JOIN b ON a.id = b.id WHERE a.price > 150 AND b.qty < 40`
- **Rows of A with no match in B**: `SELECT a.id, a.name FROM a LEFT JOIN b ON a.id = b.id WHERE b.id IS NULL`
- **One file, filter only**: `SELECT a.id, a.name, a.price FROM a WHERE a.price >= 100 AND a.category != 'Audio'`

Memory is peak private bytes (mapped file pages not counted).
