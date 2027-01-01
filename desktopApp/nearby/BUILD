load("@rules_cc//cc:cc_binary.bzl", "cc_binary")

cc_binary(
    name = "ripple-nearby",
    srcs = ["helper.cc"],
    deps = [
        "//connections:core",
        "//connections:core_types",
        "//connections/implementation:internal",
        "//internal/platform:base",
        "@abseil-cpp//absl/strings",
        "@nlohmann_json//:json",
    ],
)
