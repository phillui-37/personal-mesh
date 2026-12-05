<#
.SYNOPSIS
Reproducible local test runner for framework/ (native Go or automatic Podman/Docker fallback).

.DESCRIPTION
Runs `go vet` and `go test -v` using native `go` if installed on PATH, or
automatically falls back to `podman run --rm` (preferred) / `docker run --rm`
with `docker.io/library/golang:1.24-alpine`. Also runs `check-publish.ps1` unless
`-SkipPublishCheck` is specified.
#>
[CmdletBinding()]
param(
    [string]$Packages = './...',
    [string]$GoImage = 'docker.io/library/golang:1.24-alpine',
    [switch]$SkipPublishCheck
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

$FrameworkDir = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path

if (-not $SkipPublishCheck) {
    Write-Output '==> Step 1: Running publish leakage and schema gate'
    & (Join-Path $PSScriptRoot 'check-publish.ps1') -FrameworkDir $FrameworkDir
    if ($LASTEXITCODE -ne 0) {
        exit $LASTEXITCODE
    }
}

Write-Output '==> Step 2: Running Go vet and tests'
$goCmd = Get-Command go -ErrorAction SilentlyContinue
if ($goCmd) {
    Write-Output ("Using native Go: {0}" -f $goCmd.Source)
    Push-Location $FrameworkDir
    try {
        & $goCmd.Source vet $Packages
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
        & $goCmd.Source test -v $Packages
        exit $LASTEXITCODE
    }
    finally {
        Pop-Location
    }
}

$runtime = Get-Command podman -ErrorAction SilentlyContinue
if (-not $runtime) {
    $runtime = Get-Command docker -ErrorAction SilentlyContinue
}
if (-not $runtime) {
    throw 'Neither native `go` nor `podman`/`docker` was found on PATH.'
}

$mountSpec = "${FrameworkDir}:/src:Z"
$containerCmd = "go vet $Packages && go test -v $Packages"
Write-Output ("Using container fallback: {0} ({1})" -f $runtime.Name, $GoImage)

& $runtime.Source run --rm -v $mountSpec -w /src $GoImage sh -c $containerCmd
exit $LASTEXITCODE
