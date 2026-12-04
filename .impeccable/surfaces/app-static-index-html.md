---
version: 1
slug: "app-static-index-html"
primary_target: "app/static/index.html"
related_targets: []
---

# File Compare: main screen (app/static/index.html)

Scope: the single screen of the local app. Visitor mode: Operate.

Audience and job: a developer or data person comparing two large files. Task: choose two files, confirm the key columns, pick a question, run, read the live figures, download the result. Important states: no files yet, file error, ready, indexing, joining, done, stopped, failed. Used occasionally, for minutes at a time, on a desktop monitor.

Constraints: no framework, no external assets or network requests, works offline. Must stay untouched: the generated SQL is shown exactly as it runs.

## Direction contract

THESIS: A monitoring dashboard for one join. The run is observed like a service: panels with live figures and time series, and a query editor with rows A and B beside them. It refuses the three-step wizard and the upload dropzone that file tools always ship.

OWN-WORLD: Dark ink-blue ground with slightly lighter titled panels and hairline borders. Four data roles carry the colour: amber for file A, sky blue for file B, green for output, violet for memory; red-orange only for differences, errors and the Stop state of the run button; green also marks a finished run. System UI type, tabular numerals, monospace only for paths, SQL and cell data. Compact density.

STORY: The user sees where to put two files, sees the suggested key mapping, presses Run, watches rows and memory move, and trusts the result because the figures and SQL are in front of them.

FIRST VIEWPORT: Top bar with breadcrumb, join strategy select and the Run button at the right. Left column, 380px: query editor with source rows A and B, key mapping, question, compared columns, generated SQL. Right: a row of four stat panels (rows out, throughput, memory, elapsed), then the join flow panel, then two time-series panels, then the results table.

FORM: Grafana-pattern dashboard with a side query editor. seed: none (pinned). Pinned by the owner: "ux to be taken from a famous data related app out there" and, when asked which, "Grafana (Recommended)". Signature move: the join flow panel, which draws the two files as bars feeding the output and fills as bytes are consumed. Motion grammar: bars fill linearly between readings (220ms) and figures are set directly from the job, never tweened; nothing animates when idle.

FINISH: unreviewed and undocumented is unfinished; this build ends with the finish review, the verdict, DESIGN.md, and every shipping raster carrying its provenance

Unresolved: whether to add a desktop installer later; whether the editor should collapse on narrow screens (it stacks above the dashboard for now).
