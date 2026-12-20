<#
.SYNOPSIS
Automated open-source publish and leakage gate for the framework/ subtree.

.DESCRIPTION
Checks framework/ for:
  1. Zero CI workflow definitions (.github/workflows, .gitlab-ci.yml, etc.).
  2. Zero private keys, live tokens, or committed secret/.env files.
  3. Zero disallowed IPv4 addresses (only 0.0.0.0, 127.0.0.0/8, and RFC 5737
     documentation ranges 192.0.2.0/24, 198.51.100.0/24, 203.0.113.0/24 allowed).
  4. Zero private/internal host domains or hardcoded user home paths.
  5. All JSON schemas in spec/*.json and example configs in deploy/config/*.json
     parse cleanly as valid JSON and conform to expected metadata.
#>
[CmdletBinding()]
param(
    [string]$FrameworkDir = ''
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

if ([string]::IsNullOrEmpty($FrameworkDir)) {
    $scriptDir = $PSScriptRoot
    if ([string]::IsNullOrEmpty($scriptDir)) {
        $scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
    }
    $FrameworkDir = Join-Path $scriptDir '..'
}
$FrameworkDir = (Resolve-Path -LiteralPath $FrameworkDir).Path
$violations = [System.Collections.Generic.List[string]]::new()

function Get-RelativePosixPath {
    param([string]$BaseDir, [string]$FullPath)
    $baseUri = [System.Uri]::new(($BaseDir.TrimEnd([char[]]@('\', '/')) + [System.IO.Path]::DirectorySeparatorChar))
    $fullUri = [System.Uri]::new($FullPath)
    return [System.Uri]::UnescapeDataString($baseUri.MakeRelativeUri($fullUri).ToString()).Replace('\', '/').TrimStart('/')
}

function Add-Violation {
    param([string]$Message)
    $violations.Add($Message)
}

function Test-AllowedIPv4 {
    param([int]$A, [int]$B, [int]$C, [int]$D)
    if ($A -eq 0 -and $B -eq 0 -and $C -eq 0 -and $D -eq 0) { return $true }
    if ($A -eq 127) { return $true }
    if ($A -eq 192 -and $B -eq 0 -and $C -eq 2) { return $true }      # RFC 5737 TEST-NET-1
    if ($A -eq 198 -and $B -eq 51 -and $C -eq 100) { return $true }   # RFC 5737 TEST-NET-2
    if ($A -eq 203 -and $B -eq 0 -and $C -eq 113) { return $true }    # RFC 5737 TEST-NET-3
    return $false
}

Write-Output "Running publish gate against: $FrameworkDir"

# Collect all files under framework/ (excluding .git if run in standalone checkout)
$allFiles = Get-ChildItem -LiteralPath $FrameworkDir -Recurse -Force -File | Where-Object {
    $_.FullName -notmatch '([\\/]\.git[\\/])'
}

# 1. Check forbidden paths (CI workflows, committed .env, private key files, secret files)
foreach ($file in $allFiles) {
    $rel = Get-RelativePosixPath -BaseDir $FrameworkDir -FullPath $file.FullName

    if (($rel -match '(^|/)\.github/workflows(/|$)' -and $rel -ne '.github/workflows/ci.yml') -or
        $rel -match '(^|/)\.gitlab-ci\.ya?ml$' -or
        $rel -match '(^|/)Jenkinsfile$' -or
        $rel -match '(^|/)\.circleci(/|$)' -or
        $rel -match '(^|/)azure-pipelines\.ya?ml$') {
        Add-Violation "CI workflow file prohibited in public framework: $rel"
    }

    if ($rel -match '(^|/)\.env(\.[^/]+)?$' -and $rel -notmatch 'env\.example$') {
        Add-Violation "Committed environment file prohibited: $rel"
    }

    if ($rel -match '\.(pem|key|p12|pfx|jks)$') {
        Add-Violation "Key/certificate material prohibited: $rel"
    }

    if ($rel -match '(^|/)deploy/secrets/' -and $file.Name -notin @('.gitkeep', 'README.md')) {
        Add-Violation "Secret payload file prohibited inside deploy/secrets/: $rel"
    }
}

# 2. Content scan for secrets, disallowed IPs, private domains, and personal paths
$pemKeyRegex    = '--' + '---BEGIN\s+[A-Z0-9 ]*PRIVATE\s+KEY---' + '--'
$secretPatterns = @(
    @{ Name = 'Private key header'; Regex = $pemKeyRegex },
    @{ Name = 'GitHub classic PAT'; Regex = '\b' + 'gh' + 'p_[A-Za-z0-9]{20,}\b' },
    @{ Name = 'GitHub fine-grained PAT'; Regex = '\b' + 'github_' + 'pat_[A-Za-z0-9_]{20,}\b' },
    @{ Name = 'OpenAI project API key'; Regex = '\b' + 'sk-' + 'proj-[A-Za-z0-9_-]{20,}\b' },
    @{ Name = 'Anthropic API key'; Regex = '\b' + 'sk-' + 'ant-[A-Za-z0-9_-]{20,}\b' },
    @{ Name = 'AWS Access Key ID'; Regex = '\b' + 'AK' + 'IA[0-9A-Z]{16}\b' },
    @{ Name = 'Slack token'; Regex = '\b' + 'xo' + 'x[baprs]-[A-Za-z0-9-]{10,}\b' },
    @{ Name = 'Telegram bot token'; Regex = '\b[0-9]{8,10}:[A-Za-z0-9_-]{35}\b' }
)

$ipv4Regex        = '(?<![0-9.])(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})(?![0-9.])'
$privateDomainRx  = '(?i)\b[a-z0-9][a-z0-9-]*\.(lan|home|home\.arpa|internal|corp|ts\.net)\b'
$localTldRx       = '(?i)(?<![:/])\b[a-z0-9][a-z0-9-]*\.local\b'
$userHomePathRx   = '(?i)(' + 'C:\\Users\\' + '|/Users/|/home/)(?!<)[A-Za-z0-9._-]+'

$rxCompiled   = [System.Text.RegularExpressions.RegexOptions]::Compiled
$rxCompiledIC = $rxCompiled -bor [System.Text.RegularExpressions.RegexOptions]::IgnoreCase
foreach ($pat in $secretPatterns) {
    $pat['Rx'] = [regex]::new($pat.Regex, $rxCompiled)
}
$ipv4Rx             = [regex]::new($ipv4Regex, $rxCompiled)
$privateDomainRxObj = [regex]::new($privateDomainRx, $rxCompiledIC)
$localTldRxObj      = [regex]::new($localTldRx, $rxCompiledIC)
$userHomePathRxObj  = [regex]::new($userHomePathRx, $rxCompiledIC)
$prefilterBranches  = @($secretPatterns | ForEach-Object { "(?:$($_.Regex))" }) + @(
    "(?:$ipv4Regex)",
    "(?:$privateDomainRx)",
    "(?:$localTldRx)",
    "(?:$userHomePathRx)"
)
$prefilterRx        = [regex]::new(($prefilterBranches -join '|'), $rxCompiledIC)

$scannedTextFiles = 0
foreach ($file in $allFiles) {
    $rel = Get-RelativePosixPath -BaseDir $FrameworkDir -FullPath $file.FullName
    if ($file.Extension -in @('.png', '.jpg', '.jpeg', '.gif', '.ico', '.pdf', '.zip', '.gz', '.exe', '.bin')) {
        Add-Violation "Binary file prohibited: $rel (extension)"
        continue
    }
    $rawBytes = [System.IO.File]::ReadAllBytes($file.FullName)
    if ([Array]::IndexOf($rawBytes, [byte]0) -ge 0) {
        Add-Violation "Binary file prohibited: $rel (NUL bytes)"
        continue
    }

    $scannedTextFiles++
    $text = [System.Text.Encoding]::UTF8.GetString($rawBytes)
    if ($text.Length -gt 0 -and $text[0] -eq [char]0xFEFF) {
        $text = $text.Substring(1)
    }
    if (-not $prefilterRx.IsMatch($text)) {
        continue
    }

    $lines = $text -split "\r?\n"
    for ($i = 0; $i -lt $lines.Length; $i++) {
        $lineNo = $i + 1
        $line = $lines[$i]

        foreach ($pat in $secretPatterns) {
            if ($pat['Rx'].IsMatch($line)) {
                Add-Violation ("{0}:{1}: potential secret match ({2})" -f $rel, $lineNo, $pat.Name)
            }
        }

        foreach ($m in $ipv4Rx.Matches($line)) {
            $a = [int]$m.Groups[1].Value
            $b = [int]$m.Groups[2].Value
            $c = [int]$m.Groups[3].Value
            $d = [int]$m.Groups[4].Value
            if ($a -le 255 -and $b -le 255 -and $c -le 255 -and $d -le 255) {
                if (-not (Test-AllowedIPv4 -A $a -B $b -C $c -D $d)) {
                    Add-Violation ("{0}:{1}: disallowed IPv4 address {2}" -f $rel, $lineNo, $m.Value)
                }
            }
        }

        $pdm = $privateDomainRxObj.Match($line)
        if ($pdm.Success) {
            Add-Violation ("{0}:{1}: private/internal domain reference '{2}'" -f $rel, $lineNo, $pdm.Value)
        }

        $ltm = $localTldRxObj.Match($line)
        if ($ltm.Success) {
            Add-Violation ("{0}:{1}: .local hostname reference '{2}'" -f $rel, $lineNo, $ltm.Value)
        }

        $uhm = $userHomePathRxObj.Match($line)
        if ($uhm.Success) {
            Add-Violation ("{0}:{1}: hardcoded user home path '{2}'" -f $rel, $lineNo, $uhm.Value)
        }
    }
}

# 3. Validate canonical JSON schemas in framework/spec/*.json
$requiredSchemas = @(
    'audit-record.schema.json',
    'consumer-result.schema.json',
    'handoff.schema.json',
    'memory-entry.schema.json',
    'memory-retrieve.schema.json',
    'node-directory.schema.json',
    'routine.schema.json',
    'shared-memory-mutation.schema.json',
    'signal.schema.json',
    'turn-manifest.schema.json',
    'user-snapshot.schema.json',
    'work-intent.schema.json'
)

$specDir = Join-Path $FrameworkDir 'spec'
foreach ($name in $requiredSchemas) {
    $path = Join-Path $specDir $name
    if (-not (Test-Path -LiteralPath $path -PathType Leaf)) {
        Add-Violation "Missing required JSON schema: spec/$name"
    }
}

function ConvertFrom-StrictJson {
    param(
        [Parameter(Mandatory = $true)]
        [string]$Raw
    )
    if ($PSVersionTable.PSVersion.Major -ge 6) {
        return (ConvertFrom-Json -InputObject $Raw -AsHashtable -NoEnumerate -ErrorAction Stop)
    }
    Add-Type -AssemblyName System.Web.Extensions
    $serializer = New-Object System.Web.Script.Serialization.JavaScriptSerializer
    $serializer.MaxJsonLength = [int]::MaxValue
    return $serializer.DeserializeObject($Raw)
}

function Get-ExactDictionaryValue {
    param(
        [Parameter(Mandatory = $true)]
        [System.Collections.IDictionary]$Dict,
        [Parameter(Mandatory = $true)]
        [string]$Name
    )
    foreach ($key in $Dict.psbase.Keys) {
        if ($key -ceq $Name) {
            return @{ Found = $true; Value = $Dict[$key] }
        }
    }
    return @{ Found = $false; Value = $null }
}

$schemaFiles = Get-ChildItem -LiteralPath $specDir -Filter '*.json' -File -ErrorAction SilentlyContinue
$validatedJsonCount = 0
foreach ($sf in $schemaFiles) {
    $rel = Get-RelativePosixPath -BaseDir $FrameworkDir -FullPath $sf.FullName
    try {
        $raw = Get-Content -LiteralPath $sf.FullName -Raw -Encoding UTF8 -ErrorAction Stop
        if ([string]::IsNullOrWhiteSpace($raw)) {
            Add-Violation ("{0}: invalid JSON (empty file)" -f $rel)
            continue
        }
        $trimmed = $raw.TrimStart()
        if ($sf.Name -like '*.schema.json' -and -not $trimmed.StartsWith('{')) {
            Add-Violation ("{0}: schema root must be a JSON object" -f $rel)
            continue
        }
        $doc = ConvertFrom-StrictJson -Raw $raw
        $validatedJsonCount++
        if ($sf.Name -like '*.schema.json') {
            if (-not ($doc -is [System.Collections.IDictionary])) {
                Add-Violation ("{0}: schema root must be a JSON object" -f $rel)
                continue
            }
            $schemaEntry = Get-ExactDictionaryValue -Dict $doc -Name '$schema'
            $titleEntry = Get-ExactDictionaryValue -Dict $doc -Name 'title'
            $typeEntry = Get-ExactDictionaryValue -Dict $doc -Name 'type'
            if (-not $schemaEntry.Found -or -not ($schemaEntry.Value -is [string]) -or
                $schemaEntry.Value -cne 'https://json-schema.org/draft/2020-12/schema') {
                $gotSchema = if (-not $schemaEntry.Found) { '' } else { [string]$schemaEntry.Value }
                Add-Violation ("{0}: expected draft 2020-12 `$schema, got '{1}'" -f $rel, $gotSchema)
            }
            if (-not $titleEntry.Found -or -not ($titleEntry.Value -is [string]) -or [string]::IsNullOrWhiteSpace($titleEntry.Value) -or
                -not $typeEntry.Found -or -not ($typeEntry.Value -is [string]) -or [string]::IsNullOrWhiteSpace($typeEntry.Value)) {
                Add-Violation ("{0}: schema must define non-empty title and type" -f $rel)
            }
        }
    }
    catch {
        Add-Violation ("{0}: invalid JSON ({1})" -f $rel, $_.Exception.Message)
    }
}

# 4. Validate example configs in framework/deploy/config/*.json
$requiredConfigs = @(
    'assistant.example.json',
    'companion.example.json',
    'edge.example.json',
    'hub.example.json',
    'log-worker.example.json'
)

$configDir = Join-Path $FrameworkDir 'deploy/config'
foreach ($name in $requiredConfigs) {
    $path = Join-Path $configDir $name
    if (-not (Test-Path -LiteralPath $path -PathType Leaf)) {
        Add-Violation "Missing required example config: deploy/config/$name"
    }
}

$configFiles = Get-ChildItem -LiteralPath $configDir -Filter '*.json' -File -ErrorAction SilentlyContinue
foreach ($cf in $configFiles) {
    $rel = Get-RelativePosixPath -BaseDir $FrameworkDir -FullPath $cf.FullName
    try {
        $raw = Get-Content -LiteralPath $cf.FullName -Raw -Encoding UTF8 -ErrorAction Stop
        if ([string]::IsNullOrWhiteSpace($raw)) {
            Add-Violation ("{0}: invalid JSON (empty file)" -f $rel)
            continue
        }
        $null = ConvertFrom-StrictJson -Raw $raw
        $validatedJsonCount++
    }
    catch {
        Add-Violation ("{0}: invalid JSON ({1})" -f $rel, $_.Exception.Message)
    }
}

if ($violations.Count -gt 0) {
    Write-Error ("PUBLISH GATE FAILED with {0} violation(s):`n - {1}" -f $violations.Count, ($violations -join "`n - "))
    exit 1
}

Write-Output ("PUBLISH GATE PASSED: scanned {0} text file(s), validated {1} JSON file(s), 0 violations." -f $scannedTextFiles, $validatedJsonCount)
exit 0
