# Copyright (c) 2026 Sudesh
# SPDX-License-Identifier: MIT

param(
    [int]$Port = 8080,
    [switch]$ReadOnly
)

$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $MyInvocation.MyCommand.Path
$ReleaseBin = Join-Path $Root "target\release\kafkaloom.exe"

if (-not (Test-Path $ReleaseBin)) {
    Write-Host "Building Kafkaloom release binary..." -ForegroundColor Cyan
    Push-Location $Root
    cargo build --release
    Pop-Location
}

$argsList = @("--desktop", "--port", "$Port")
if ($ReadOnly) {
    $argsList += "--read-only"
}

Write-Host "Launching Kafkaloom Desktop Window on http://127.0.0.1:$Port ..." -ForegroundColor Green
& $ReleaseBin @argsList
