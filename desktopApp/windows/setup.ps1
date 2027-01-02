param([switch]$BuildHelper)
$ErrorActionPreference = "Stop"
Push-Location "$PSScriptRoot/../service"
try {
    if (!(Get-Command uv -ErrorAction SilentlyContinue)) {
        throw "Install uv, then run setup again."
    }
    uv sync --locked --no-dev
    if ($LASTEXITCODE) { throw "Locked Python environment setup failed" }
    if (!(Test-Path config.toml)) { Copy-Item config.example.toml config.toml }
    uv run --locked --no-dev python -m unittest discover -s tests -v
    if ($LASTEXITCODE) { throw "Service checks failed" }
    if ($BuildHelper) { & "$PSScriptRoot/../helper/build.ps1" }
} finally { Pop-Location }
