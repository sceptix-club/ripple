param([string]$Workspace = (Join-Path $env:TEMP "ripple-nearby-57d15d4"))
$ErrorActionPreference = "Stop"
$rev = "57d15d4a602de38c0394baa936f1ed33c1cb240f"
if (!(Test-Path $Workspace)) {
    git init $Workspace
    if ($LASTEXITCODE) { throw "Cannot create Nearby workspace" }
}
Push-Location $Workspace
try {
    if (!(Test-Path ".git/refs") -or !(Test-Path ".git/HEAD")) { throw "Use a fresh workspace" }
    if ((Get-Content ".git/HEAD") -ne $rev) {
        if (git branch --list) { throw "Use a fresh workspace" }
        git fetch --depth 1 https://github.com/google/nearby.git $rev
        if ($LASTEXITCODE) { throw "Cannot fetch pinned Nearby" }
        git checkout --detach $rev
        if ($LASTEXITCODE) { throw "Cannot checkout pinned Nearby" }
    }
    uv run --project "$PSScriptRoot/../service" --locked --no-dev python "$PSScriptRoot/prepare.py" $Workspace
    if ($LASTEXITCODE) { throw "Cannot prepare Nearby" }
    $target = "connections/ripple"
    New-Item -ItemType Directory -Force $target | Out-Null
    Copy-Item "$PSScriptRoot/BUILD","$PSScriptRoot/main.cc" -Destination $target
    bazel build --check_visibility=false --linkopt=windowsapp.lib --cxxopt=/std:c++20 --cxxopt=/EHsc --copt=/DGITHUB_BUILD //connections/ripple:ripple_nearby
    if ($LASTEXITCODE) { throw "Nearby build failed" }
    Copy-Item "bazel-bin/connections/ripple/ripple_nearby.exe" $PSScriptRoot
} finally { Pop-Location }
