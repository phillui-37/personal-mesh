<#
.SYNOPSIS
Generic PowerShell 7 template for a bidirectional SSH tunnel (-L and -R) between
a Windows model-edge node and a remote VPS running model-hub.

.DESCRIPTION
Replace all placeholder defaults via parameters or a private wrapper script.
Never commit real hostnames, IPs, usernames, or SSH key paths to the public repo.

.EXAMPLE
pwsh -NoLogo -NoProfile -File .\ssh-tunnel.example.ps1 `
  -VpsHost "hub.example.invalid" `
  -VpsUser "tunnel" `
  -SshKeyPath "C:\path\to\tunnel_ed25519" `
  -RemoteRelayPort 11401 `
  -NodePort 14200 `
  -DryRun
#>
[CmdletBinding()]
param(
    [string]$VpsHost = '<VPS_HOST>',
    [string]$VpsUser = '<VPS_USER>',
    [int]$VpsSshPort = 22,
    [string]$SshKeyPath = '<SSH_KEY_PATH>',
    [int]$LocalHubForwardPort = 14100,
    [int]$RemoteHubPort = 14100,
    [int]$RemoteRelayPort = 11401,
    [int]$NodePort = 14200,
    [int]$ReconnectDelaySeconds = 5,
    [switch]$Loop,
    [switch]$DryRun
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

if ($VpsHost -match '^<.*>$' -or $VpsUser -match '^<.*>$' -or $SshKeyPath -match '^<.*>$') {
    throw 'Replace placeholder values (<VPS_HOST>, <VPS_USER>, <SSH_KEY_PATH>) before running.'
}

$sshExe = (Get-Command ssh -ErrorAction Stop).Source
$sshArgs = @(
    '-N',
    '-o', 'BatchMode=yes',
    '-o', 'ExitOnForwardFailure=yes',
    '-o', 'ServerAliveInterval=30',
    '-o', 'ServerAliveCountMax=3',
    '-o', 'IdentitiesOnly=yes',
    '-o', 'StrictHostKeyChecking=yes',
    '-i', $SshKeyPath,
    '-p', "$VpsSshPort",
    '-L', "127.0.0.1:${LocalHubForwardPort}:127.0.0.1:${RemoteHubPort}",
    '-R', "127.0.0.1:${RemoteRelayPort}:127.0.0.1:${NodePort}",
    "${VpsUser}@${VpsHost}"
)

if ($DryRun) {
    Write-Output "DRY RUN: $sshExe $($sshArgs -join ' ')"
    exit 0
}

do {
    & $sshExe @sshArgs
    $exitCode = $LASTEXITCODE
    if (-not $Loop) {
        exit $exitCode
    }
    Write-Warning "SSH tunnel exited with code $exitCode; retrying in ${ReconnectDelaySeconds}s..."
    Start-Sleep -Seconds $ReconnectDelaySeconds
} while ($Loop)
