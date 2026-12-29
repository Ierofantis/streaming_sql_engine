# RowReaper

A Windows desktop app that answers questions about Excel and CSV files in three steps:
choose the files, say what you want to find, watch the rows arrive. It is the desktop
twin of the web app in `app/`, written in C# (.NET 10, WPF) on top of the
library's Rust engine. The installed app needs neither Python nor Rust.

![Result](docs/5-result.png)

## Run it

From this folder (`desktop`), with the .NET 10 SDK:

    dotnet run --project src/StreamingSql.Desktop -c Release

    dotnet test                                   # 75 tests: both engines, questions, files, licenses
    dotnet run --project src/StreamingSql.Desktop -c Release -- --tour docs/tour
                                                  # the app walks itself through and saves screenshots

The question is put with buttons, and the query they write can be edited by hand.
Asking in plain language (through OpenAI, with a license key) is built but switched
off for now: set `QuestionViewModel.AskInWordsOffered` to `true` to show it again.

## How it is put together (domain-driven design)

| Project | Role |
|---|---|
| `StreamingSql.Domain` | The model, with no dependencies. Five bounded contexts: **Licensing** (`License`), **Files** (`Workspace` aggregate, `DataFile`, `TableName`), **Questions** (`Comparison` aggregate that turns choices into SQL, `ColumnMatcher` domain service), **Querying** (SQL parser, planner, `QueryPlan`, evaluator), **Runs** (`Run` aggregate with its measurements). |
| `StreamingSql.Application` | Use cases (`WorkspaceService`, `QuestionService`, `RunService`, `LicenseService`) and the ports they need (`IFileInspector`, `IQueryEngine`, `IResultFiles`, `ILanguageModel`, `ISampleFiles`, `IMemoryProbe`). |
| `StreamingSql.Infrastructure` | Adapters: CSV reader/writer, Excel sheets, the streaming join engine, OpenAI, sample files, result files. |
| `StreamingSql.Desktop` | WPF presentation (MVVM). `App.xaml.cs` is the composition root. |

## The engine

Queries run on the Rust engine of the `streaming-sql-engine` library, the same one
the Python package uses, built as a plain Windows library (`sse_native.dll`) with no
Python in it:

    powershell -ExecutionPolicy Bypass -File native\build.ps1

It needs Rust (https://rustup.rs). The engine is built from this repository's `native/`
folder; its C interface is `native/src/capi.rs`. `RustQueryEngine` is the adapter behind the `IQueryEngine` port.

The first file of a query is cut into ranges that are read on several cores at once.
Each joined file is memory-mapped and found through an index of about ten bytes a row.
Rows come out in the order of the first file whatever the number of cores.

**Cores.** Next to Run there is a choice of how many cores a run may use. The app
proposes all but one, so the computer stays responsive; the result shows the engine
and the cores that were really used.

Supported: `SELECT … FROM … [LEFT] JOIN … ON a = b … WHERE …` with
`= != < <= > >= AND OR NOT IN [NOT] LIKE IS [NOT] NULL`. In a `LIKE` pattern `%` is any text and `_` one
character; case counts, and `NOT LIKE` keeps empty cells. Not supported: `ORDER BY`, `GROUP BY`,
functions, arithmetic, subqueries.

Measured on this machine (8 cores):

| Files | Cores | Time | Memory |
|---|---|---|---|
| 4 files of 1 million rows, joined on one key | 7 | 0.6 s | about 40 MB |
| 2 files of 100 million rows (12 GB) | 8 | 40 s | under 1 GB |
| the same | 4 | 56 s | under 1 GB |
| the same | 1 | 156 s | under 1 GB |

Without `sse_native.dll` beside it, and for files the Rust engine cannot read (UTF-16,
a delimiter that is not one byte), the app falls back to a built-in C# engine that
gives the same rows on one core and holds the joined files in memory.

The icon is drawn by `tools/make-icon.ps1`, which writes `src/StreamingSql.Desktop/app.ico`.

## Licenses

Everything is free except asking in plain language, which needs a license key.
A key is the holder's name and an optional last day, signed with a private key that
only the maker has; the app holds the public half and checks keys offline.

    dotnet run --project tools/StreamingSql.LicenseTool -c Release -- issue "Acme Ltd" --days 365
    dotnet run --project tools/StreamingSql.LicenseTool -c Release -- issue "Acme Ltd"            # never runs out

The signing key is at `%USERPROFILE%\.streaming-sql\license-signing-key.pem`, outside
this folder. Keep it private and back it up: without it no new keys can be made, and
with it anyone can make them. The customer pastes the key in step 2 under
"Describe it in words"; it is saved in `%LOCALAPPDATA%\RowReaper\license.key`.

## Installer

    powershell -ExecutionPolicy Bypass -File installer\build.ps1

writes `installer\RowReaper-<version>.msi` (about 46 MB). It installs for the
current user without administrator rights, needs no .NET on the computer, adds Start
menu and desktop shortcuts, and uninstalls from Windows Settings. A newer version
installs over an older one; the version comes from `StreamingSql.Desktop.csproj`.
