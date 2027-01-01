load("@rules_cc//cc:cc_binary.bzl", "cc_binary")
load("@rules_cc//cc:cc_test.bzl", "cc_test")

cc_binary(
    name = "ripple-nearby",
    srcs = ["helper.cc"],
    deps = [
        "//connections:core",
        "//connections:core_types",
        "//connections/implementation:internal",
        "//internal/platform:base",
        "//internal/platform/implementation/windows",
        "@abseil-cpp//absl/strings",
        "@nlohmann_json//:json",
    ],
)

cc_test(
    name = "executor_test",
    srcs = ["executor_test.cc", "windows_executor.h"],
    deps = [
        "//internal/platform:base",
        "@abseil-cpp//absl/time",
    ],
)
