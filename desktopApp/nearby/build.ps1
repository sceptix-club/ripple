$ErrorActionPreference = 'Stop'
$revision = 'c93bb2ef55099bb20142c283c26a9599cb874d6b'
$dir = Join-Path $env:TEMP "ripple-nearby-$revision"
if (!(Test-Path $dir)) {
    git clone --no-checkout https://github.com/google/nearby.git $dir
    if ($LASTEXITCODE) { throw 'Nearby clone failed' }
}
Push-Location $dir
try {
    git checkout --detach $revision
    if ($LASTEXITCODE) { throw 'Nearby checkout failed' }
    git submodule update --init --recursive
    if ($LASTEXITCODE) { throw 'Nearby submodule checkout failed' }
    python "$PSScriptRoot/prepare.py"
    if ($LASTEXITCODE) { throw 'Nearby preparation failed' }
    bazel build -c opt --copt=/DGITHUB_BUILD --copt=/DNO_INTEL_PIE --linkopt=windowsapp.lib --check_visibility=false //connections/ripple:ripple-nearby
    if ($LASTEXITCODE) { throw 'Helper build failed' }
    Copy-Item bazel-bin/connections/ripple/ripple-nearby.exe "$PSScriptRoot/.."
} finally { Pop-Location }
