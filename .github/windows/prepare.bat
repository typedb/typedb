@echo off
REM This Source Code Form is subject to the terms of the Mozilla Public
REM License, v. 2.0. If a copy of the MPL was not distributed with this
REM file, You can obtain one at https://mozilla.org/MPL/2.0/.

REM install dependencies needed for build
git apply .github\windows\git.patch
if %errorlevel% neq 0 (
    echo "Failed to apply patch. Regenerate it with 'git diff'. Exiting...";
    exit /b %errorlevel%
)

choco install .github\windows\dependencies.config --yes --no-progress
if %errorlevel% neq 0 exit /b %errorlevel%

REM the runner preinstalls a newer Rust; build with the same version as the Bazel toolchain
rustup toolchain install 1.93.0 --profile minimal
if %errorlevel% neq 0 exit /b %errorlevel%
rustup default 1.93.0
if %errorlevel% neq 0 exit /b %errorlevel%

REM permanently set variables for Bazel build
SETX BAZEL_SH "C:\Program Files\Git\usr\bin\bash.exe"
SETX CARGO_NET_GIT_FETCH_WITH_CLI true
