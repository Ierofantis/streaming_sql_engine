# Product

<!-- impeccable:product-schema 1 -->

## Platform

web

## Stack

FastAPI server with a single static page (plain HTML, CSS and JavaScript, no framework and no build step). It runs on the user's machine and opens in their browser. Proposed by the assistant and approved by the owner.

## Users

Technical users: developers and data people who install the package with pip. They have two or more large files (CSV, TSV, JSONL or Excel), often too big for a spreadsheet, and need to know which rows match, which are missing from one side, and which differ.

## Product Purpose

The app is a local workbench on top of the streaming-sql-engine library. The user adds files as tables, writes SQL or asks for it in plain language, and watches the query run live. Every run goes through the library's own `Engine`, and the app exposes every engine option with an explanation. It doubles as the demonstration of the engine: speed and memory use are shown while the job runs. Success is a correct result file plus a visible, believable memory and throughput figure.

## Positioning

The same query can be run on the Rust path, the lookup join, the merge join, the file index join or Polars by changing one setting, and the runs table puts their time and memory side by side. Each run happens in its own process, so the memory figure on screen is the cost of that run alone.

## Operating Context

Runs locally; files never leave the machine. One query at a time. Results are written to a CSV in the app's working folder and can be downloaded. Typical data: shop catalogs against supplier feeds, joined on EAN or SKU.

## Capabilities and Constraints

- Inputs: CSV, TSV, JSONL; Excel (.xlsx) is converted to CSV once.
- Queries: what the engine supports: SELECT with qualified columns, JOIN and LEFT JOIN on one equality, WHERE with comparisons, AND, OR, NOT, IN and IS NULL. Ready-made comparisons of two tables are offered as SQL to edit.
- Table registration: file table, plain source, sorted source, file index. Engine options: Rust path and threads, Polars, first match only, debug.
- The page explains each run: the steps the engine will take, the equivalent Python code, and the engine's debug log.
- No aggregations, no fuzzy matching, no writing back to source systems.
- Plain language to SQL uses the OpenAI API, with the user's own key. Only the question and table and column names are sent, never rows.

## Brand Commitments

The interface follows Grafana's layout and interaction patterns (the owner's choice), without its name, logo or assets. There is no product name beyond the library name.

## Evidence on Hand

- A demo data generator (`app/demo.py`) that writes a synthetic catalog and supplier feed with known shares of missing rows and price differences. It is labelled synthetic in the interface.
- Live measurements from the user's own runs. No benchmark figures are claimed in the interface.

## Product Principles

1. Show the work: every number on screen comes from the running job.
2. The measurement must be honest: one process per run, baseline shown, no cherry-picked figures.
3. The user can always see and check what will run (the generated SQL and the column mapping).
4. Local first: nothing is uploaded.
