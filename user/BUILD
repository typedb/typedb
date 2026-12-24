# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at https://mozilla.org/MPL/2.0/.

load("@typedb_dependencies//tool/checkstyle:rules.bzl", "checkstyle_test")
load("@rules_rust//rust:defs.bzl", "rust_library", "rustfmt_test")
package(default_visibility = ["//visibility:public"])

rust_library(
    name = "user",
    crate_root = "lib.rs",
    srcs = glob([
        "*.rs",
    ]),
    deps = [
        "//answer",
        "//common/lending_iterator",
        "//common/error",
        "//common/primitive",
        "//database",
        "//executor",
        "//query",
        "//resource",
        "//storage",
        "//system",
        "@typeql//rust:typeql",
        "@crates//:rand",
        "@crates//:uuid",
    ]
)

rustfmt_test(
    name = "rustfmt_test",
    targets = [
        ":user",
    ],
    size = "small",
)

checkstyle_test(
    name = "checkstyle",
    include = glob(["*"]),
    exclude = glob([
        "Cargo.*",
    ]),
    license_type = "mpl-header",
)
