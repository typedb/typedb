# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at https://mozilla.org/MPL/2.0/.

load("@typedb_dependencies//tool/checkstyle:rules.bzl", "checkstyle_test")
load("@rules_rust//rust:defs.bzl", "rust_library", "rust_test", "rustfmt_test")
package(default_visibility = ["//visibility:public",])

rust_library(
    name = "test_utils_server",
    srcs = ["test_utils_server.rs"],
    data = ["//server:config.yml"],
    deps = [
        "//common/concurrency",
        "//database",
        "//resource",
        "//server",
        "//util/test:test_utils",

        "@crates//:tokio",
    ]
)

rust_test(
    name = "test_database_operator",
    srcs = ["database_operator.rs"],
    deps = [
        "//common/concurrency",
        "//database/tests:test_utils_database",
        "//server",
        "//util/test:test_utils",

        "@crates//:tokio",
    ]
)

rust_test(
    name = "test_encryption",
    srcs = ["encryption.rs"],
    deps = [
        "//server",

        ":test_utils_server",

        "@crates//:tokio",
        "@crates//:tokio-rustls",
    ]
)

rust_test(
    name = "test_event_logging",
    srcs = ["event_logging.rs"],
    deps = [
        "//diagnostics",
        "//resource",
        "//server",

        ":test_utils_server",

        "@typedb_protocol//grpc/rust:typedb_protocol",

        "@crates//:serde_json",
        "@crates//:tokio",
        "@crates//:tokio-stream",
        "@crates//:tonic",
        "@crates//:uuid",
    ]
)

rust_test(
    name = "test_migration",
    srcs = ["migration.rs"],
    data = glob(["fixtures/*"]),
    deps = [
        "//common/concurrency",
        "//common/options",
        "//concept",
        "//database",
        "//diagnostics",
        "//resource",
        "//server",
        "//storage",
        "//util/test:test_utils",

        "@crates//:prost",
        "@crates//:tokio",
        "@typedb_protocol//grpc/rust:typedb_protocol",
    ],
)

rustfmt_test(
    name = "rustfmt_test",
    targets = [
        ":test_utils_server",
        ":test_database_operator",
        ":test_event_logging",
        ":test_encryption",
        ":test_migration",
    ],
    size = "small",
)

checkstyle_test(
    name = "checkstyle",
    include = glob(["*"]),
    exclude = glob([
        "fixtures/*",
        "Cargo.*"
    ]),
    license_type = "mpl-header",
)
