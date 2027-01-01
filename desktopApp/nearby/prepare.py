"""Prepare a disposable checkout of the pinned public Nearby sources for Bazel 8."""

import shutil
from pathlib import Path

source = Path(__file__).resolve().parent
target = Path("connections/ripple")
target.mkdir(exist_ok=True)
for file in ("BUILD", "helper.cc", "executor_test.cc", "windows_executor.h"):
    shutil.copyfile(source / file, target / file)

# Protobuf and gloop otherwise require incompatible Abseil compatibility levels.
module = Path("MODULE.bazel")
override = 'single_version_override(module_name="abseil-cpp",version="20260817.0")'
if override not in module.read_text():
    with module.open("a") as output:
        output.write("\n" + override + "\n")

# Use cppwinrt from the Windows SDK and disable optional Intel PIE.
windows = Path("internal/platform/implementation/windows")
build = windows / "BUILD"
omit = (
    "//third_party/WinRT:",
    "//third_party/intel/pie",
    "//buildenv/target:",
    ":windows_executor",
)
lines = build.read_text().splitlines()
build.write_text(
    "\n".join(
        line.replace('"@protobuf//json"', '"@protobuf//src/google/protobuf/json"')
        for line in lines
        if not any(token in line for token in omit)
    )
    + "\n"
)
executor = Path("location/nearby/apps/better_together/windows/common/windows_executor.h")
for name in ("single_thread_executor.h", "single_thread_executor.cc"):
    path = windows / name
    path.write_text(
        path.read_text().replace(
            executor.as_posix(), "internal/platform/implementation/windows/windows_executor.h"
        )
    )
shutil.copyfile(source / "windows_executor.h", windows / "windows_executor.h")
if '"windows_executor.h"' not in build.read_text():
    build.write_text(
        build.read_text().replace(
            '"single_thread_executor.h",', '"single_thread_executor.h", "windows_executor.h",'
        )
    )
