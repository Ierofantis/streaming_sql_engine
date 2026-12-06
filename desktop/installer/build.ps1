# Builds installer\StreamingSql-<version>.msi: the app as one self-contained file
# (no .NET needed on the other computer), wrapped in a per-user Windows installer.
#   powershell -ExecutionPolicy Bypass -File installer\build.ps1
$ErrorActionPreference = 'Stop'
$here = $PSScriptRoot
$root = Split-Path $here -Parent
# The dotnet on the PATH may be a runtime without the SDK; take the first one that has an SDK.
$dotnet = @('dotnet', (Join-Path $env:LOCALAPPDATA 'Microsoft\dotnet\dotnet.exe')) |
    Where-Object { (Get-Command $_ -ErrorAction SilentlyContinue) -and (& $_ --list-sdks 2>$null) } | Select-Object -First 1
if (-not $dotnet) { throw 'The .NET 10 SDK is needed to build: https://aka.ms/dotnet/download' }

[xml]$project = Get-Content (Join-Path $root 'src\StreamingSql.Desktop\StreamingSql.Desktop.csproj')
$version = ($project.Project.PropertyGroup | Where-Object { $_.Version } | Select-Object -First 1).Version

# The Rust engine first, so that the app is published with it.
& (Join-Path $root 'native\build.ps1')

$publish = Join-Path $here 'publish'
if (Test-Path $publish) { Remove-Item $publish -Recurse -Force }
& $dotnet publish (Join-Path $root 'src\StreamingSql.Desktop') -c Release -r win-x64 --self-contained `
    -p:PublishSingleFile=true -p:IncludeNativeLibrariesForSelfExtract=true -p:DebugType=none -o $publish -v q --nologo
if ($LASTEXITCODE -ne 0) { throw 'The app did not build.' }

$wix = Join-Path $here '.wix\wix.exe'
if (-not (Test-Path $wix)) {
    & $dotnet tool install wix --version 5.0.2 --tool-path (Join-Path $here '.wix')
    if ($LASTEXITCODE -ne 0) { throw 'The WiX tool could not be installed.' }
}

$msi = Join-Path $here "StreamingSql-$version.msi"
Push-Location $here
try {
    & $wix build StreamingSql.wxs -arch x64 -d "Version=$version" -o $msi
    if ($LASTEXITCODE -ne 0) { throw 'The installer did not build.' }
}
finally { Pop-Location }
Remove-Item (Join-Path $here "StreamingSql-$version.wixpdb") -ErrorAction SilentlyContinue
Write-Host "Installer: $msi ($([math]::Round((Get-Item $msi).Length / 1MB)) MB)"
