# Builds the Rust engine of the streaming-sql-engine library as a plain Windows
# library (no Python in it) and puts it in native\bin\sse_native.dll, where the
# app's projects pick it up.
#   powershell -ExecutionPolicy Bypass -File native\build.ps1 [-Library <path to streaming_sql_engine>]
param([string]$Library = $env:STREAMING_SQL_ENGINE)
$ErrorActionPreference = 'Stop'
$here = $PSScriptRoot
# The library is the repository this folder sits in.
if (-not $Library) { $Library = Split-Path (Split-Path $here -Parent) -Parent }
$crate = Join-Path $Library 'native'
if (-not (Test-Path (Join-Path $crate 'src\capi.rs'))) { throw "The library's Rust code was not found at $crate. Pass -Library <path to streaming_sql_engine>." }

$cargo = @('cargo', (Join-Path $env:USERPROFILE '.cargo\bin\cargo.exe')) | Where-Object { Get-Command $_ -ErrorAction SilentlyContinue } | Select-Object -First 1
if (-not $cargo) { throw 'Rust is needed to build the engine: https://rustup.rs' }

Push-Location $crate
try {
    & $cargo build --release --no-default-features --features capi --target-dir (Join-Path $here 'target')
    if ($LASTEXITCODE -ne 0) { throw 'The Rust engine did not build.' }
}
finally { Pop-Location }

New-Item -ItemType Directory -Force (Join-Path $here 'bin') | Out-Null
Copy-Item (Join-Path $here 'target\release\sse_native.dll') (Join-Path $here 'bin\sse_native.dll') -Force
Write-Host "Rust engine: $(Join-Path $here 'bin\sse_native.dll')"
