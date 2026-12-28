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

REM the runner preinstalls a newer Rust; build with the Bazel toolchain version from MODULE.bazel
set "GET_RUST_VERSION=[regex]::Match((Get-Content -Raw MODULE.bazel), 'RUST_VERSION = .([0-9.]+).').Groups[1].Value"
for /f %%v in ('powershell -NoProfile -Command "%GET_RUST_VERSION%"') do set RUST_VERSION=%%v
if not defined RUST_VERSION (
    echo "Failed to find the Rust version in MODULE.bazel. Exiting..."
    exit /b 1
)
IF /I "%PROCESSOR_ARCHITECTURE%"=="ARM64" rustup set default-host aarch64-pc-windows-msvc
rustup toolchain install %RUST_VERSION% --profile minimal
if %errorlevel% neq 0 exit /b %errorlevel%
rustup default %RUST_VERSION%
if %errorlevel% neq 0 exit /b %errorlevel%

REM permanently set variables for Bazel build
SETX BAZEL_SH "C:\Program Files\Git\usr\bin\bash.exe"
SETX CARGO_NET_GIT_FETCH_WITH_CLI true
REM ring compiles with clang on Windows ARM64
IF /I "%PROCESSOR_ARCHITECTURE%"=="ARM64" SETX CC_aarch64_pc_windows_msvc "C:\Program Files\LLVM\bin\clang.exe"
