# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at https://mozilla.org/MPL/2.0/.

load("@rules_rust//rust:defs.bzl", "rust_library", "rust_test", "rustfmt_test")
rustfmt_test(
    name = "rustfmt_test",
    targets = [
        ":database",
        ":test_crate_database",
    ],
    size = "small",
)

load("@typedb_dependencies//tool/checkstyle:rules.bzl", "checkstyle_test")

rust_library(
    name = "database",
    srcs = glob([
        "*.rs",
        "migration/*.rs",
    ]),
    deps = [
        "//common/bytes",
        "//common/cache",
        "//common/concurrency",
        "//common/error",
        "//common/fail_point",
        "//common/logger",
        "//common/options",
        "//common/versioning",
        "//compiler",
        "//concept",
        "//diagnostics",
        "//durability",
        "//encoding",
        "//executor",
        "//function",
        "//ir",
        "//query",
        "//resource",
        "//storage",

        "@typeql//rust:typeql",
        "@crates//:itertools",
        "@crates//:rand",
        "@crates//:rocksdb",
        "@crates//:serde",
        "@crates//:serde_yaml2",
        "@crates//:tracing",
        "@crates//:tokio",
        "@crates//:xxhash-rust",
    ],
    visibility = ["//visibility:public"],
)

rust_test(
    name = "test_crate_database",
    crate = ":database",
    deps = ["//util/test:test_utils"],
)

checkstyle_test(
    name = "checkstyle",
    include = glob([
        "*",
        "migration/*.rs",
    ]),
    exclude = glob([
        "Cargo.*",
    ]),
    license_type = "mpl-header",
)
