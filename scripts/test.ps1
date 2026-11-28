# Requires PowerShell 5.1+ and Cargo. No extra PowerShell modules.
[CmdletBinding()]
param(
    [switch]$Live,
    [ValidateSet('All', 'Read', 'ChangeEvent', 'Sql', 'Web')]
    [string]$Stage = 'All',
    [string[]]$Database = @('all'),
    [string[]]$SuiteId = @(),
    [string]$ConfigFile = '',
    [switch]$List
)
$ErrorActionPreference = 'Stop'
# Cargo emits build progress on stderr. A native nonzero exit is handled explicitly below.
$PSNativeCommandUseErrorActionPreference = $false
$root = Split-Path -Parent $PSScriptRoot
$matrix = Get-Content -LiteralPath (Join-Path $PSScriptRoot 'test-matrix.json') -Raw | ConvertFrom-Json
$typeInventory = Get-Content -LiteralPath (Join-Path $PSScriptRoot 'type-inventory.json') -Raw | ConvertFrom-Json
$connectorRoster = @($typeInventory.connectors | ForEach-Object { [string]$_.id })
if ($connectorRoster.Count -ne 6 -or @($connectorRoster | Select-Object -Unique).Count -ne 6) {
    throw 'type-inventory.json must declare six unique connector identities.'
}
$allowedConfigNames = @($matrix.suites.required_env | Select-Object -Unique)
function Import-TestConfig {
    param([Parameter(Mandatory)][string]$Path)
    if (-not (Test-Path -LiteralPath $Path -PathType Leaf)) {
        throw "Live test configuration does not exist: $Path"
    }
    $values = @{}
    $lineNumber = 0
    foreach ($rawLine in [IO.File]::ReadAllLines($Path, [Text.Encoding]::UTF8)) {
        $lineNumber++
        if ([string]::IsNullOrWhiteSpace($rawLine) -or $rawLine.TrimStart().StartsWith('#')) {
            continue
        }
        $separator = $rawLine.IndexOf('=')
        if ($separator -le 0) {
            throw "Invalid test configuration at line ${lineNumber}: expected KEY=VALUE"
        }
        $name = $rawLine.Substring(0, $separator).Trim()
        $value = $rawLine.Substring($separator + 1)
        if ($name -notin $allowedConfigNames) {
            throw "Unknown test configuration key '$name' at line $lineNumber"
        }
        if ($values.ContainsKey($name)) {
            throw "Duplicate test configuration key '$name' at line $lineNumber"
        }
        if ([string]::IsNullOrEmpty($value)) {
            throw "Empty test configuration value for '$name' at line $lineNumber"
        }
        $values[$name] = $value
    }
    $imported = [Collections.Generic.List[string]]::new()
    foreach ($name in $values.Keys) {
        # Explicit process environment variables remain useful for CI and override the local file.
        if ([string]::IsNullOrEmpty([Environment]::GetEnvironmentVariable($name, 'Process'))) {
            [Environment]::SetEnvironmentVariable($name, $values[$name], 'Process')
            $imported.Add($name)
        }
    }
    return $imported.ToArray()
}
$databases = if ($Database -contains 'all') { @($connectorRoster) } else { @($Database | Select-Object -Unique) }
foreach ($db in $databases) {
    if ($db -notin $connectorRoster) { throw "Unknown database '$db'. Available: $($connectorRoster -join ', ')" }
}
$knownSuiteIds = @($matrix.suites | ForEach-Object { [string]$_.id })
foreach ($requestedSuite in $SuiteId) {
    if ($requestedSuite -notin $knownSuiteIds) {
        throw "Unknown suite '$requestedSuite'. Use -List to see registered suites."
    }
}
$stages = if ($Stage -eq 'All') { @('Read', 'ChangeEvent', 'Sql') } else { @($Stage) }
function Get-SuiteStageDatabases {
    param([Parameter(Mandatory)]$Suite, [Parameter(Mandatory)][string]$StageName)
    if ($null -ne $Suite.stage_databases) {
        return @($Suite.stage_databases.$StageName)
    }
    return @($Suite.databases)
}
function Test-SuiteCovers {
    param([Parameter(Mandatory)]$Suite, [Parameter(Mandatory)][string]$DatabaseName,
        [Parameter(Mandatory)][string]$StageName)
    return $StageName -in @($Suite.stages) -and
        $DatabaseName -in @(Get-SuiteStageDatabases -Suite $Suite -StageName $StageName)
}
function Test-SuiteIntersectsSelection {
    param([Parameter(Mandatory)]$Suite, [string[]]$DatabaseNames, [string[]]$StageNames)
    foreach ($part in $StageNames) {
        foreach ($db in $DatabaseNames) {
            if (Test-SuiteCovers -Suite $Suite -DatabaseName $db -StageName $part) {
                return $true
            }
        }
    }
    return $false
}
$selected = @($matrix.suites | Where-Object {
    $suite = $_
    ($SuiteId.Count -eq 0 -or $suite.id -in $SuiteId) -and
    (Test-SuiteIntersectsSelection -Suite $suite -DatabaseNames $databases -StageNames $stages) -and
    ($suite.mode -eq 'Local' -or $Live)
})
if ($List) {
    $selected | Select-Object id, mode, @{n='Stages';e={$_.stages -join ','}}, @{n='Credentials';e={$_.required_env -join ','}} | Format-Table -AutoSize
    return
}
Get-Command cargo -ErrorAction Stop | Out-Null
$configPath = if ([string]::IsNullOrWhiteSpace($ConfigFile)) {
    Join-Path $PSScriptRoot 'test.txt'
} elseif ([IO.Path]::IsPathRooted($ConfigFile)) {
    $ConfigFile
} else {
    Join-Path (Get-Location) $ConfigFile
}
$configPath = [IO.Path]::GetFullPath($configPath)
$runId = (Get-Date -Format 'yyyyMMdd-HHmmss') + '-' + [guid]::NewGuid().ToString('N').Substring(0,8)
$out = Join-Path $root "target\test-results\$runId"
New-Item -ItemType Directory -Path $out -Force | Out-Null
$oldArtifacts = [Environment]::GetEnvironmentVariable('CDC_TEST_ARTIFACT_DIR', 'Process')
$oldTypeEvidenceArtifacts = [Environment]::GetEnvironmentVariable('CDC_TYPE_QUALIFICATION_ARTIFACT_DIR', 'Process')
$env:CDC_TEST_ARTIFACT_DIR = $out
$env:CDC_TYPE_QUALIFICATION_ARTIFACT_DIR = Join-Path $out 'type-evidence'
$results = [Collections.Generic.List[object]]::new()
$importedConfigKeys = @()
Push-Location $root
try {
    if ($Live -and (Test-Path -LiteralPath $configPath)) {
        $importedConfigKeys = @(Import-TestConfig -Path $configPath)
    }
    $secrets = @(Get-ChildItem Env: | Where-Object {
        $_.Name -match '^(CDC_MYSQL|PG_CDC(16|17)?)_.*PASSWORD$' -and $_.Value
    } | ForEach-Object { $_.Value })
    foreach ($suite in $selected) {
        $timer = [Diagnostics.Stopwatch]::StartNew()
        $log = Join-Path $out "$($suite.id).log"
        $status = 'PASS'
        $detail = ''
        $blockingPrerequisite = $null
        $missing = @($suite.required_env | Where-Object { -not [Environment]::GetEnvironmentVariable($_, 'Process') })
        $exitCode = -1
        $lines = [Collections.Generic.List[string]]::new()
        try {
            if ($missing.Count) {
                $status = 'REQUIRES_LIVE'
                $detail = "Missing environment: $($missing -join ', ')"
                $lines.Add($detail)
                continue
            }
            $arguments = @($suite.args)
            # Run each registered suite once even when it covers both Read and ChangeEvent.
            $savedPreference = $ErrorActionPreference
            $ErrorActionPreference = 'Continue'
            try {
                & cargo @arguments 2>&1 | ForEach-Object {
                    $line = $_.ToString()
                    foreach ($secret in $secrets) { $line = $line.Replace($secret, '[REDACTED]') }
                    $lines.Add($line)
                }
                $exitCode = $LASTEXITCODE
            } finally { $ErrorActionPreference = $savedPreference }
            if ($exitCode -ne 0) { throw "Cargo exited with code $exitCode" }
            if (-not ($lines -match 'test result: ok\. [1-9][0-9]* passed;')) {
                throw 'No passing test was executed; check the test filter in test-matrix.json.'
            }
        } catch {
            $status = 'FAIL'
            $detail = $_.Exception.Message
            foreach ($secret in $secrets) { $detail = $detail.Replace($secret, '[REDACTED]') }
            if ($suite.id -match '^postgresql_(15|16|17)\.postgis_(spatial|native_sink)$' -and
                @($lines | Where-Object { $_ -match 'pg_available_extensions has no postgis entry' }).Count -gt 0) {
                $blockingPrerequisite = 'POSTGIS_SERVER_PACKAGE_MISSING'
                $detail = 'PostGIS server package is missing from this PostgreSQL instance; native spatial qualification remains unverified.'
            }
            $lines.Add($detail)
        } finally {
            $timer.Stop()
            $lines | Set-Content -LiteralPath $log -Encoding UTF8
            $stageDatabases = [ordered]@{}
            foreach ($part in @($suite.stages | Where-Object { $_ -in $stages })) {
                $stageDatabases[$part] = @(Get-SuiteStageDatabases -Suite $suite -StageName $part |
                    Where-Object { $_ -in $databases })
            }
            $results.Add([pscustomobject]@{
            suite=$suite.id; mode=$suite.mode
            databases=@($suite.databases | Where-Object { $_ -in $databases })
            stages=@($suite.stages | Where-Object { $_ -in $stages })
            stage_databases=[pscustomobject]$stageDatabases; status=$status
            seconds=[math]::Round($timer.Elapsed.TotalSeconds,2); exit_code=$exitCode; detail=$detail
            blocking_prerequisite=$blockingPrerequisite; log=$log
            })
        }
    }
    $coverage = @(foreach ($db in $databases) {
        foreach ($part in $stages) {
            $unsupported = @($matrix.unsupported | Where-Object { $_.database -eq $db -and $_.stage -eq $part })
            $states = @{}
            foreach ($mode in @('Local','Live')) {
                $checks = @($results | Where-Object {
                    $_.mode -eq $mode -and (Test-SuiteCovers -Suite $_ -DatabaseName $db -StageName $part)
                })
                $registered = @($matrix.suites | Where-Object {
                    $_.mode -eq $mode -and (Test-SuiteCovers -Suite $_ -DatabaseName $db -StageName $part)
                })
                $states[$mode] = if ($unsupported.Count) { 'UNSUPPORTED' }
                    elseif (@($checks | Where-Object status -eq 'FAIL').Count) { 'FAIL' }
                    elseif (@($checks | Where-Object status -eq 'REQUIRES_LIVE').Count) { 'REQUIRES_LIVE' }
                    elseif ($checks.Count) { 'PASS' }
                    elseif ($registered.Count) { 'REQUIRES_LIVE' }
                    elseif ($mode -eq 'Local' -and $part -eq 'Read') { 'REQUIRES_LIVE' }
                    else { 'MISSING_TEST' }
            }
            [pscustomobject]@{ Database=$db; Stage=$part; Local=$states.Local; Live=$states.Live }
        }
    })
    $failed = @($results | Where-Object status -eq 'FAIL').Count -gt 0 -or
        @($coverage | Where-Object { $_.Local -eq 'MISSING_TEST' -or $_.Live -eq 'MISSING_TEST' }).Count -gt 0
    $report = [ordered]@{ run_id=$runId; live=[bool]$Live; success=(-not $failed); coverage=$coverage; results=@($results.ToArray()) }
    $report | ConvertTo-Json -Depth 10 | Set-Content -LiteralPath (Join-Path $out 'summary.json') -Encoding UTF8
    $coverage | Format-Table -AutoSize | Out-Host
    Write-Host "Report: $out\summary.json"
    if ($failed) { exit 1 }
} finally {
    Pop-Location
    [Environment]::SetEnvironmentVariable('CDC_TEST_ARTIFACT_DIR', $oldArtifacts, 'Process')
    [Environment]::SetEnvironmentVariable('CDC_TYPE_QUALIFICATION_ARTIFACT_DIR', $oldTypeEvidenceArtifacts, 'Process')
    foreach ($name in $importedConfigKeys) {
        Remove-Item -LiteralPath "Env:$name" -ErrorAction SilentlyContinue
    }
}
