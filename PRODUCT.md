# Product

<!-- impeccable:product-schema 1 -->

## Platform

web

## Stack

FastAPI server with static pages (plain HTML, CSS and JavaScript, no framework and no build step). It runs on the user's machine and opens in their browser. Proposed by the assistant and approved by the owner.

## Users

People who work with data files but are not necessarily programmers: shop owners, buyers, accountants, analysts. They have two or more Excel or CSV files, often too big for a spreadsheet, and need to know which rows match, which are missing from one side, and which differ. Developers who want the same thing in code are the second audience.

## Product Purpose

A three-step wizard on top of the streaming-sql-engine library: add files, say what you want, get the result. The user never chooses how the query runs; the engine does it in Rust when it can. Success is a correct result file, reached without writing SQL, plus a visible, believable speed and memory figure.

## Positioning

Large files are compared on an ordinary laptop, in seconds, without uploading them anywhere. The question can be asked in plain language or assembled from buttons built out of the files' own column names. The app also teaches the library: every run can be copied as a short Python script.

## Operating Context

Runs locally; files never leave the machine. One query at a time. Results are written to a CSV in the app's working folder and can be downloaded. Typical data: shop catalogs against supplier feeds, joined on EAN or SKU.

## Capabilities and Constraints

- Inputs: Excel (.xlsx, .xlsm, .xlsb, .xls, .ods; one sheet per table) and CSV or TSV. Up to 12 files. A sheet is written out once as CSV by the library, in Rust.
- Step 1, Files: choose files with the system dialog or paste a path; or create two sample files.
- Step 2, Question: plain language (OpenAI, with the user's own key; only the question and table and column names are sent, never rows), or buttons: match columns, which rows to show, conditions, result columns. The query is always shown and editable.
- Step 3, Result: live rows, speed, memory and time; first 300 rows; CSV download; the same run as a Python script.
- A guide page explains the same three steps with the library.
- Queries: what the engine supports: JOIN and LEFT JOIN on one equality, WHERE with comparisons, AND, OR, NOT, IN and IS NULL. No aggregations, no sorting, no fuzzy matching, no writing back to source files.
- Engine choices (join algorithm, sorting, threads) are not exposed.

## Brand Commitments

The interface keeps the dark monitoring-dashboard look of the earlier version (the owner's choice), without any other product's name, logo or assets. There is no product name beyond the library name.

## Evidence on Hand

- A sample data generator (`app/demo.py`) that writes a synthetic catalog and supplier feed with known shares of missing rows and price differences.
- Live measurements from the user's own runs. No benchmark figures are claimed in the interface.

## Product Principles

1. One decision per screen: files, then the question, then the result.
2. The user can always see and check what will run.
3. Every number on screen comes from the running job: one process per run, baseline shown.
4. Local first: nothing is uploaded.
5. No engine vocabulary in the interface. Speed is the engine's job, not the user's.
