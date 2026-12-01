# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at https://mozilla.org/MPL/2.0/.

load("@rules_rust//rust:defs.bzl", "rust_library", "rust_test", "rustfmt_test")
rustfmt_test(
    name = "rustfmt_test",
    targets = [
        ":encoding",
        ":test_crate_encoding",
    ],
    size = "small",
)

load("@typedb_dependencies//tool/checkstyle:rules.bzl", "checkstyle_test")
package(default_visibility = [
    ":__subpackages__",
    "//answer:__subpackages__",
    "//compiler:__subpackages__",
    "//concept:__subpackages__",
    "//database:__subpackages__",
    "//executor:__subpackages__",
    "//function:__subpackages__",
    "//inference:__subpackages__",
    "//ir:__subpackages__",
    "//server:__subpackages__",
    "//system:__subpackages__",
    "//query:__subpackages__",
    "//system:__subpackages__",
    "//tests/behaviour:__subpackages__",
    "//tests/benchmarks:__subpackages__",
])

rust_library(
    name = "encoding",
    crate_root = "encoding.rs",
    srcs = glob([
        "*.rs",
        "*/*.rs",
        "*/*/*.rs",
    ]),
    deps = [
        "//common/bytes",
        "//common/error",
        "//common/lending_iterator",
        "//common/logger",
        "//common/primitive",
        "//common/structural_equality",
        "//durability",
        "//resource",
        "//storage",

        "@typeql//rust:typeql",

        "@crates//:bincode",
        "@crates//:chrono",
        "@crates//:chrono-tz",
        "@crates//:itertools",
        "@crates//:tracing",
        "@crates//:seahash",
        "@crates//:serde",
        "@crates//:rand",
        "@crates//:rocksdb",
    ],
)

rust_test(
    name = "test_crate_encoding",
    crate = ":encoding",
    deps = [
        "@crates//:rand",
    ],
)

checkstyle_test(
    name = "checkstyle",
    include = glob([
        "*",
        "graph/*",
        "graph/common/*",
        "graph/definition/*",
        "graph/thing/*",
        "graph/type_/*",
        "layout/*",
        "value/*",
    ]),
    exclude = glob([
        "Cargo.*",
    ]),
    license_type = "mpl-header",
)
