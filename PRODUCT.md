# Product

<!-- impeccable:product-schema 1 -->

## Platform

web

## Stack

FastAPI server with a single static page (plain HTML, CSS and JavaScript, no framework and no build step). It runs on the user's machine and opens in their browser. Proposed by the assistant and approved by the owner.

## Users

Technical users: developers and data people who install the package with pip. They have two or more large files (CSV, TSV, JSONL or Excel), often too big for a spreadsheet, and need to know which rows match, which are missing from one side, and which differ.

## Product Purpose

File Compare is a local app on top of the streaming-sql-engine library. The user picks two or more files (up to twelve), maps the key columns, chooses a question and watches the join run live. It doubles as the demonstration of the engine: speed and memory use are shown while the job runs. Success is a correct result file plus a visible, believable memory and throughput figure.

## Positioning

The join streams one file row by row against a compact on-disk index of the other, so memory stays far below the size of the files. Each run happens in its own process, so the memory figure on screen is the cost of that run alone. The same job can be re-run with the in-memory hash join to see the difference.

## Operating Context

Runs locally; files never leave the machine. One comparison at a time. Results are written to a CSV in the app's working folder and can be downloaded. Typical data: shop catalogs against supplier feeds, joined on EAN or SKU.

## Capabilities and Constraints

- Inputs: CSV, TSV, JSONL; Excel (.xlsx) is converted to CSV once.
- Questions: rows in all files, rows only in one of them, rows whose compared values differ. With more than two files, every other file is matched against file A and the run is one join per extra file.
- Join strategies: file index (low memory), in-memory hash, merge (both files sorted by key).
- Keys are compared as text; compared values as numbers when both are numeric.
- No aggregations, no fuzzy matching, no writing back to source systems.
- No AI features: the owner ruled them out for this version.
- The engine generates and shows the SQL for every run.

## Brand Commitments

The interface follows Grafana's layout and interaction patterns (the owner's choice), without its name, logo or assets. There is no product name beyond "File Compare" and the library name.

## Evidence on Hand

- A demo data generator (`app/demo.py`) that writes a synthetic catalog and supplier feed with known shares of missing rows and price differences. It is labelled synthetic in the interface.
- Live measurements from the user's own runs. No benchmark figures are claimed in the interface.

## Product Principles

1. Show the work: every number on screen comes from the running job.
2. The measurement must be honest: one process per run, baseline shown, no cherry-picked figures.
3. The user can always see and check what will run (the generated SQL and the column mapping).
4. Local first: nothing is uploaded.
