@echo off
REM This Source Code Form is subject to the terms of the Mozilla Public
REM License, v. 2.0. If a copy of the MPL was not distributed with this
REM file, You can obtain one at https://mozilla.org/MPL/2.0/.

REM needs to be called such that software installed
REM by Chocolatey in prepare.bat is accessible
CALL refreshenv

REM ring compiles with clang on Windows ARM64
IF /I "%PROCESSOR_ARCHITECTURE%"=="ARM64" SET "PATH=%PATH%;C:\Program Files\LLVM\bin"

REM build file
cargo build --profile=release
if %errorlevel% neq 0 exit /b %errorlevel%
cargo build --profile=release -p typedb_admin_bin
if %errorlevel% neq 0 exit /b %errorlevel%
copy target\release\typedb_server_bin.exe  .\
copy target\release\typedb_admin_bin.exe  .\


SET DEPLOY_ARTIFACT_USERNAME=%REPO_TYPEDB_USERNAME%
SET DEPLOY_ARTIFACT_PASSWORD=%REPO_TYPEDB_PASSWORD%
git rev-parse HEAD > version_snapshot.txt
set /p VER=<version_snapshot.txt
SET DEPLOY_TARGET=//:deploy-typedb-all
REM TODO: deploy typedb-all on Windows ARM64 once Console and Loader are published for it
IF /I "%PROCESSOR_ARCHITECTURE%"=="ARM64" SET DEPLOY_TARGET=//:deploy-server-windows-arm64-zip
CALL bazel --output_base=C:\b --windows_enable_symlinks run --config=ci --define version=%VER% --enable_runfiles %DEPLOY_TARGET% -- snapshot
