"""Prepare a disposable checkout of the pinned Nearby revision for MSVC."""

import subprocess
import sys
from pathlib import Path

ROOT = Path(sys.argv[1]).resolve()
revision = subprocess.check_output(
    ["git", "-C", str(ROOT), "rev-parse", "HEAD"], text=True
).strip()
if revision != "57d15d4a602de38c0394baa936f1ed33c1cb240f":
    raise SystemExit("Use the pinned Nearby revision in a disposable workspace.")


def original(path):
    return subprocess.check_output(
        ["git", "-C", str(ROOT), "show", "HEAD:" + path]
    ).decode()


base = "internal/platform/implementation/windows/"
build = original(base + "BUILD")
build = build.replace('    compatible_with = ["//buildenv/target:non_prod"],\n', "")
build = build.replace('        "//third_party/WinRT:winrt",\n', "")
build = build.replace('        "single_thread_executor.cc",\n', "")
build = build.replace(
    "//location/nearby/apps/better_together/windows/common:windows_executor",
    "//internal/platform/implementation/shared:executor",
)
build = build.replace('        ":wifi_intel",\n', "")
start = build.index('cc_library(\n    name = "wifi_intel",')
end = build.index("\n)", start)
build = build[:start] + build[end + 2 :]
hotspot = original(base + "wifi_hotspot_medium.cc")
hotspot = hotspot.replace(
    '#include "internal/platform/implementation/windows/wifi_intel.h"', ""
)
start = hotspot.index(
    "      if (NearbyFlags", hotspot.index("medium_status_ |= kMediumStatusBeaconing;")
)
end = hotspot.index("      return true;", hotspot.index("Intel PIE disabled", start))
hotspot = (
    hotspot[:start] + "      hotspot_credentials->SetFrequency(-1);\n" + hotspot[end:]
)
start = hotspot.index("    // Initialize Intel PIE")
end = hotspot.index("    if (!connected)", start)
hotspot = (
    hotspot[:start]
    + "    bool connected = wifi_hotspot_native_.ConnectToWifiNetwork(ssid, password);\n"
    + hotspot[end:]
)
if "WifiIntel" in hotspot or "third_party/intel" in build:
    raise RuntimeError("unexpected Nearby revision")
for name, text in {
    "BUILD": build,
    "wifi_hotspot_medium.cc": hotspot,
    "single_thread_executor.h": """#pragma once
#include "internal/platform/implementation/shared/single_thread_executor.h"
namespace nearby::windows { using SingleThreadExecutor = ::nearby::shared::SingleThreadExecutor; }
""",
}.items():
    (ROOT / base / name).write_text(text, encoding="utf8")
