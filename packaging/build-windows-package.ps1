# Copyright (c) 2026 Sudesh
# SPDX-License-Identifier: MIT

param(
    [string]$BinaryPath = "target\release\kafkaloom.exe",
    [string]$Version = "0.1.0"
)

$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent (Split-Path -Parent $MyInvocation.MyCommand.Path)
Push-Location $Root

try {
    if (-not (Test-Path $BinaryPath)) {
        Write-Host "Release binary not found at $BinaryPath — building..." -ForegroundColor Cyan
        cargo build --release
    }

    $DistDir = Join-Path $Root "dist"
    $StageDir = Join-Path $DistDir "kafkaloom-windows-x86_64"
    New-Item -ItemType Directory -Force -Path $StageDir | Out-Null
    Remove-Item "$StageDir\*" -Recurse -Force -ErrorAction SilentlyContinue

    Copy-Item $BinaryPath (Join-Path $StageDir "kafkaloom.exe")
    Copy-Item (Join-Path $Root "LICENSE") $StageDir
    Copy-Item (Join-Path $Root "README.md") $StageDir
    Copy-Item (Join-Path $Root "docker-compose.yml") $StageDir
    Copy-Item (Join-Path $Root "launch-desktop.ps1") $StageDir

    # Add a convenient Start-Menu shortcut installer inside the portable zip
    $shortcutScript = @'
# Copyright (c) 2026 Sudesh
# SPDX-License-Identifier: MIT
$dir = Split-Path -Parent $MyInvocation.MyCommand.Path
$wsh = New-Object -ComObject WScript.Shell
$lnk = $wsh.CreateShortcut("$env:APPDATA\Microsoft\Windows\Start Menu\Programs\Kafkaloom.lnk")
$lnk.TargetPath = Join-Path $dir "kafkaloom.exe"
$lnk.Arguments = "--desktop"
$lnk.WorkingDirectory = $dir
$lnk.Description = "Kafkaloom — Kafka Cluster Management Studio"
$lnk.Save()
Write-Host "Created Start Menu shortcut for Kafkaloom!" -ForegroundColor Green
'@
    Set-Content -Path (Join-Path $StageDir "install-shortcut.ps1") -Value $shortcutScript

    $ZipPath = Join-Path $DistDir "kafkaloom-$Version-windows-x86_64.zip"
    if (Test-Path $ZipPath) { Remove-Item $ZipPath -Force }
    Compress-Archive -Path "$StageDir\*" -DestinationPath $ZipPath -CompressionLevel Optimal
    Write-Host "Built portable package: $ZipPath" -ForegroundColor Green

    # Build MSI automatically if WiX v4 CLI is installed
    $wix = Get-Command wix -ErrorAction SilentlyContinue
    if ($wix) {
        $MsiPath = Join-Path $DistDir "kafkaloom-$Version-windows-x86_64.msi"
        & wix build (Join-Path $Root "packaging\kafkaloom.wxs") -d "BinPath=$BinaryPath" -o $MsiPath
        Write-Host "Built Windows MSI installer: $MsiPath" -ForegroundColor Green
    } else {
        Write-Host "WiX CLI not installed locally — skipped .msi generation (portable .zip created; CI builds .msi automatically)." -ForegroundColor Yellow
    }
} finally {
    Pop-Location
}
