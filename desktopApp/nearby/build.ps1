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
    New-Item -ItemType Directory -Force connections/ripple | Out-Null
    Copy-Item "$PSScriptRoot/BUILD","$PSScriptRoot/helper.cc" connections/ripple
    # Pin the same Abseil revision across protobuf and gloop.
    if (!(Select-String -Quiet -Path MODULE.bazel -Pattern "single_version_override.*abseil-cpp")) {
        Add-Content -Encoding Ascii MODULE.bazel 'single_version_override(module_name="abseil-cpp",version="20260817.0")'
    }
    bazel build -c opt --check_visibility=false //connections/ripple:ripple-nearby
    if ($LASTEXITCODE) { throw 'Helper build failed' }
    Copy-Item bazel-bin/connections/ripple/ripple-nearby.exe "$PSScriptRoot/.."
} finally { Pop-Location }
