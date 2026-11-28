# Offline results and live evidence deliberately have separate authorities.
[CmdletBinding()]
param(
    [switch]$Live,
    [string]$ConfigFile = '',
    [string]$BaselineFile = '',
    [string]$OutputDirectory = '',
    [string[]]$AdditionalTypeEvidenceDirectory = @()
)

$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $false
. (Join-Path $PSScriptRoot 'qualification-route-suites.ps1')
. (Join-Path $PSScriptRoot 'qualification-web-path-gate.ps1')
. (Join-Path $PSScriptRoot 'qualification-v04-web-preview.ps1')
$root = Split-Path -Parent $PSScriptRoot
$config = Get-Content -LiteralPath (Join-Path $PSScriptRoot 'qualification-matrix.json') -Raw | ConvertFrom-Json
$typeInventory = Get-Content -LiteralPath (Join-Path $PSScriptRoot 'type-inventory.json') -Raw | ConvertFrom-Json
$legacy = Get-Content -LiteralPath (Join-Path $PSScriptRoot 'test-matrix.json') -Raw | ConvertFrom-Json
$connectorRoster = @($typeInventory.connectors | ForEach-Object { [string]$_.id })
if ($connectorRoster.Count -ne 6 -or @($connectorRoster | Select-Object -Unique).Count -ne 6) {
    throw 'type-inventory.json must declare six unique connector identities.'
}
$roleRoster = @($config.implemented) + @($config.source_only) + @($config.unsupported)
if ($roleRoster.Count -ne $connectorRoster.Count -or
    @($roleRoster | Select-Object -Unique).Count -ne $connectorRoster.Count -or
    @($roleRoster | Where-Object { $_ -notin $connectorRoster }).Count -gt 0) {
    throw 'Every inventory connector must have exactly one implementation-role declaration.'
}
$config | Add-Member -NotePropertyName databases -NotePropertyValue $connectorRoster -Force

if (-not $OutputDirectory) {
    $OutputDirectory = Join-Path $root ('target/qualification/' + [guid]::NewGuid().ToString('N'))
}
$out = [IO.Path]::GetFullPath($OutputDirectory)
New-Item -ItemType Directory -Path $out -Force | Out-Null

$typePath = Join-Path $out 'types.json'
$recoveryPath = Join-Path $out 'recovery.json'
$sourcePath = Join-Path $out 'live-source.json'
$sinkPath = Join-Path $out 'live-sink.json'
$transactionRecoveryPath = Join-Path $out 'transaction-recovery.json'
$capabilityInvalidationPath = Join-Path $out 'live-capability-invalidation.json'
$routePath = Join-Path $out 'route-smoke.json'
$webPreviewPath = Join-Path $out 'v04-web-preview.json'
$catalogRoutePath = Join-Path $out 'postgresql-catalog-type-routes.json'
$mysqlRoutePath = Join-Path $out 'mysql-native-type-routes.json'
$summaryPath = Join-Path $out 'summary.json'
foreach ($path in @($typePath, $recoveryPath, $sourcePath, $sinkPath, $transactionRecoveryPath, $capabilityInvalidationPath, $routePath, $webPreviewPath, $catalogRoutePath, $mysqlRoutePath, $summaryPath)) {
    if (Test-Path -LiteralPath $path) { Remove-Item -LiteralPath $path }
}

$results = [Collections.Generic.List[object]]::new()
$previous = @{}
$secrets = @()

function Set-RunEnvironment([string]$Name, [string]$Value) {
    if (-not $previous.ContainsKey($Name)) {
        $previous[$Name] = [Environment]::GetEnvironmentVariable($Name, 'Process')
    }
    [Environment]::SetEnvironmentVariable($Name, $Value, 'Process')
}

function Clear-RunEnvironment([string]$Name) {
    if (-not $previous.ContainsKey($Name)) {
        $previous[$Name] = [Environment]::GetEnvironmentVariable($Name, 'Process')
    }
    Remove-Item -LiteralPath "Env:$Name" -ErrorAction SilentlyContinue
    if ([Environment]::GetEnvironmentVariables('Process').Contains($Name)) {
        throw "Could not clear run environment variable: $Name"
    }
}

function Add-DatabaseEnvironment([object]$Suite) {
    $required = @($Suite.required_env | Where-Object { -not [string]::IsNullOrWhiteSpace($_) })
    $id = [string]$Suite.id
    if ($id -match '^mysql_(5_7|8_0|8_4)\.') {
        $port = switch ($Matches[1]) {
            '5_7' { 'CDC_MYSQL57_PORT' }
            '8_0' { 'CDC_MYSQL80_PORT' }
            '8_4' { 'CDC_MYSQL84_PORT' }
        }
        $required += @('CDC_MYSQL_HOST', 'CDC_MYSQL_WRITER_USER', $port)
        if ([string]$Suite.category -eq 'source') {
            $required += 'CDC_MYSQL_READER_USER'
        }
    }
    return @($required | Select-Object -Unique)
}

function Get-SourceFixtureList([object]$Suite) {
    if ($null -eq $Suite.source_fixtures) {
        return @()
    }
    return @($Suite.source_fixtures)
}

function Run-Suite([object]$Suite, [string[]]$Required, [bool]$Execute) {
    $existingEvidence = [System.Collections.Generic.HashSet[string]]::new([StringComparer]::OrdinalIgnoreCase)
    if ($typeEvidenceDirectory -and (Test-Path -LiteralPath $typeEvidenceDirectory -PathType Container)) {
        foreach ($file in Get-ChildItem -LiteralPath $typeEvidenceDirectory -File -Filter '*.json') {
            $null = $existingEvidence.Add($file.FullName)
        }
    }
    $missing = @($Required | Where-Object {
        -not [string]::IsNullOrWhiteSpace($_) -and
        [string]::IsNullOrWhiteSpace([Environment]::GetEnvironmentVariable($_, 'Process'))
    })
    $status = 'REQUIRES_LIVE'
    $exitCode = $null
    $lines = [Collections.Generic.List[string]]::new()

    if (-not $Execute) {
        $missing = @('LIVE_MODE_NOT_REQUESTED')
    } elseif ($missing.Count -eq 0) {
        $saved = $ErrorActionPreference
        $ErrorActionPreference = 'Continue'
        try {
            & cargo @($Suite.args) 2>&1 | ForEach-Object {
                $line = $_.ToString()
                foreach ($secret in $secrets) {
                    $line = $line.Replace($secret, '[REDACTED]')
                }
                $lines.Add($line)
            }
            $exitCode = $LASTEXITCODE
        } finally {
            $ErrorActionPreference = $saved
        }
        $status = if ($exitCode -eq 0 -and ($lines -match 'test result: ok\. [1-9][0-9]* passed;')) {
            'PASS'
        } else {
            'FAIL'
        }
    }

    $blockingPrerequisite = $null
    if ($status -eq 'FAIL' -and $Suite.id -match '^postgresql_(15|16|17)\.postgis_(spatial|native_sink)$' -and
        @($lines | Where-Object { $_ -match 'pg_available_extensions has no postgis entry' }).Count -gt 0) {
        $blockingPrerequisite = 'POSTGIS_SERVER_PACKAGE_MISSING'
    }

    $logName = "$($Suite.id).log"
    $lines | Set-Content -LiteralPath (Join-Path $out $logName) -Encoding UTF8
    $evidenceArtifacts = @()
    if ($typeEvidenceDirectory -and (Test-Path -LiteralPath $typeEvidenceDirectory -PathType Container)) {
        $evidenceArtifacts = @(Get-ChildItem -LiteralPath $typeEvidenceDirectory -File -Filter '*.json' |
            Where-Object { -not $existingEvidence.Contains($_.FullName) } |
            ForEach-Object { [IO.Path]::GetRelativePath($root, $_.FullName).Replace('\', '/') })
    }
    $sourceFixtures = @(Get-SourceFixtureList $Suite)
    $record = [pscustomobject]@{
        id                          = [string]$Suite.id
        mode                        = [string]$Suite.mode
        category                    = [string]$Suite.category
        status                      = $status
        blocking_prerequisite       = $blockingPrerequisite
        exit_code                   = $exitCode
        missing_environment         = $missing
        required_for_live_qualified = [bool]$Suite.required_for_live_qualified
        databases                   = @($Suite.databases)
        source_fixtures             = if ([string]$Suite.category -eq 'sink' -and $sourceFixtures.Count -eq 0) {
            @($connectorRoster)
        } else {
            $sourceFixtures
        }
        log                         = $logName
        evidence_artifacts          = $evidenceArtifacts
    }
    $results.Add($record) | Out-Null
}

function Get-SuiteResult([string]$Id) {
    return $results | Where-Object { $_.id -eq $Id } | Select-Object -First 1
}

function Protect-ReportArtifacts([string]$Directory) {
    $extensions = @('.json', '.jsonl', '.log', '.txt')
    $files = @(Get-ChildItem -LiteralPath $Directory -File -Recurse | Where-Object {
        $_.Extension -in $extensions
    })
    $matches = 0
    foreach ($file in $files) {
        $content = [IO.File]::ReadAllText($file.FullName)
        $updated = $content
        foreach ($secret in $secrets) {
            if (-not [string]::IsNullOrEmpty($secret) -and
                $updated.IndexOf($secret, [StringComparison]::Ordinal) -ge 0) {
                $matches++
                $updated = $updated.Replace($secret, '[REDACTED]')
            }
        }
        if ($updated -cne $content) {
            [IO.File]::WriteAllText($file.FullName, $updated, [Text.UTF8Encoding]::new($false))
        }
    }
    return [ordered]@{
        status = if ($matches -eq 0) { 'PASS' } else { 'FAIL' }
        files_scanned = $files.Count
        matches_redacted = $matches
    }
}

function Get-StableReportDigest([System.Collections.IDictionary]$Report) {
    $stable = [ordered]@{}
    foreach ($key in $Report.Keys) {
        if ($key -notin @('run_id', 'summary_digest')) { $stable[$key] = $Report[$key] }
    }
    $bytes = [Text.Encoding]::UTF8.GetBytes(($stable | ConvertTo-Json -Depth 40 -Compress))
    $algorithm = [Security.Cryptography.SHA256]::Create()
    try {
        return [BitConverter]::ToString($algorithm.ComputeHash($bytes)).Replace('-', '').ToLowerInvariant()
    } finally {
        $algorithm.Dispose()
    }
}

function Redact-ReportObject($Value) {
    if ($Value -is [string]) {
        foreach ($secret in $secrets) {
            if (-not [string]::IsNullOrEmpty($secret)) { $Value = $Value.Replace($secret, '[REDACTED]') }
        }
        return $Value
    }
    if ($Value -is [System.Collections.IDictionary]) {
        foreach ($key in @($Value.Keys)) { $Value[$key] = Redact-ReportObject $Value[$key] }
    } elseif ($Value -is [System.Collections.IList]) {
        for ($index = 0; $index -lt $Value.Count; $index++) {
            $Value[$index] = Redact-ReportObject $Value[$index]
        }
    } elseif ($null -ne $Value -and $Value -is [pscustomobject]) {
        foreach ($property in $Value.PSObject.Properties) {
            $property.Value = Redact-ReportObject $property.Value
        }
    }
    return $Value
}

# Validate the semantic registry before running tests. This prevents a future
# configuration from silently turning a 6+6 qualification into 36 live links.
$roster = @($connectorRoster)
if ($roster.Count -ne 6 -or @($roster | Select-Object -Unique).Count -ne 6) {
    throw 'type-inventory.json must provide six unique source fixtures.'
}
$sourceSpecs = @($config.live_qualification.sources)
$sinkSpecs = @($config.live_qualification.sinks)
$capabilityInvalidationSpecs = @($config.live_qualification.capability_invalidation)
$webPreviewSpecs = @($config.live_qualification.v04_web_preview)
$requiredPg15WebPreviews = @($roster | ForEach-Object { "$_.v04_web_preview_to_postgresql_15" })
if ($sourceSpecs.Count -ne 6 -or $sinkSpecs.Count -ne 6) {
    throw 'live_qualification must declare exactly six source and six sink components.'
}
if ($capabilityInvalidationSpecs.Count -lt 1) {
    throw 'live_qualification must register at least one capability invalidation suite.'
}
if ($webPreviewSpecs.Count -ne 20 -or @($webPreviewSpecs | Select-Object -Unique).Count -ne 20 -or
    @($requiredPg15WebPreviews | Where-Object { $_ -notin $webPreviewSpecs }).Count -gt 0) {
    throw 'live_qualification must register 20 distinct v0.4 Web preview routes, including all six sources to PostgreSQL 15.'
}
$sourceIds = @($sourceSpecs | ForEach-Object { [string]$_.database })
$sinkIds = @($sinkSpecs | ForEach-Object { [string]$_.database })
if (($sourceIds -join ',') -ne (@($config.databases) -join ',') -or
    ($sinkIds -join ',') -ne (@($config.databases) -join ',')) {
    throw 'live_qualification source and sink components must follow the six-database roster exactly.'
}
if ((@($sourceSpecs | ForEach-Object { $_.database }) -join ',') -ne ($roster -join ',') -or
    (@($sinkSpecs | ForEach-Object { $_.database }) -join ',') -ne ($roster -join ',')) {
    throw 'live source and sink component rosters must match the six implemented databases.'
}

$suiteDefinitions = @($legacy.suites)
foreach ($sourceSpec in $sourceSpecs) {
    $suiteIds = @([string]$sourceSpec.suite)
    if ($null -ne $sourceSpec.additional_suites) {
        $suiteIds += @($sourceSpec.additional_suites | ForEach-Object { [string]$_ })
    }
    foreach ($suiteId in $suiteIds) {
        $sourceSuite = $suiteDefinitions | Where-Object { $_.id -eq $suiteId } | Select-Object -First 1
        if ($null -eq $sourceSuite -or [string]$sourceSuite.mode -ne 'Live' -or
            [string]$sourceSuite.category -ne 'source' -or
            -not (@($sourceSuite.databases) -contains [string]$sourceSpec.database)) {
            throw "Source suite $suiteId must be a live source suite for $($sourceSpec.database)."
        }
        if ($suiteId -ne [string]$sourceSpec.suite -and
            -not [bool]$sourceSuite.required_for_live_qualified) {
            throw "Additional source suite $suiteId must be required for live qualification."
        }
    }
}
foreach ($suiteId in $capabilityInvalidationSpecs) {
    $suite = $suiteDefinitions | Where-Object { $_.id -eq $suiteId } | Select-Object -First 1
    if ($null -eq $suite -or [string]$suite.mode -ne 'Live' -or
        [string]$suite.category -ne 'capability_invalidation' -or
        -not [bool]$suite.required_for_live_qualified) {
        throw "Capability invalidation suite $suiteId must be registered as live capability_invalidation."
    }
}
foreach ($suiteId in $webPreviewSpecs) {
    $suite = $suiteDefinitions | Where-Object { $_.id -eq $suiteId } | Select-Object -First 1
    if ($null -eq $suite -or [string]$suite.mode -ne 'Live' -or
        [string]$suite.category -ne 'v04_web_preview' -or
        'Web' -notin @($suite.stages)) {
        throw "v0.4 Web preview suite $suiteId must be registered as a live Web preview."
    }
}
foreach ($sinkSpec in $sinkSpecs) {
    $suiteIds = @([string]$sinkSpec.suite)
    if ($null -ne $sinkSpec.additional_suites) {
        $suiteIds += @($sinkSpec.additional_suites | ForEach-Object { [string]$_ })
    }
    foreach ($suiteId in $suiteIds) {
        $sinkSuite = $suiteDefinitions | Where-Object { $_.id -eq $suiteId } | Select-Object -First 1
        if ($null -eq $sinkSuite -or [string]$sinkSuite.mode -ne 'Live' -or
            [string]$sinkSuite.category -ne 'sink' -or
            -not (@($sinkSuite.databases) -contains [string]$sinkSpec.database)) {
            throw "Sink suite $suiteId must be a live sink suite for $($sinkSpec.database)."
        }
        if ($suiteId -ne [string]$sinkSpec.suite -and
            -not [bool]$sinkSuite.required_for_live_qualified) {
            throw "Additional sink suite $suiteId must be required for live qualification."
        }
        if ($suiteId -eq [string]$sinkSpec.suite -and @(Get-SourceFixtureList $sinkSuite).Count -gt 0) {
            throw "Primary sink suite $suiteId must derive source fixtures from type-inventory.json."
        }
    }
}

Push-Location $root
try {
    if ($Live -and $ConfigFile) {
        $allowed = @($legacy.suites.required_env | Select-Object -Unique)
        $seen = @{}
        foreach ($line in [IO.File]::ReadAllLines([IO.Path]::GetFullPath($ConfigFile))) {
            if ([string]::IsNullOrWhiteSpace($line) -or $line.TrimStart().StartsWith('#')) { continue }
        $parts = $line.Split([char[]]@('='), 2, [System.StringSplitOptions]::None)
            if ($parts.Count -ne 2 -or $parts[0].Trim() -notin $allowed -or [string]::IsNullOrEmpty($parts[1])) {
                throw 'Invalid live configuration entry (values withheld).'
            }
            $name = $parts[0].Trim()
            if ($seen.ContainsKey($name)) { throw "Duplicate configuration key: $name" }
            $seen[$name] = $true
            if (-not [Environment]::GetEnvironmentVariable($name, 'Process')) {
                Set-RunEnvironment $name $parts[1]
            }
        }
    }
    $secrets = @(Get-ChildItem Env: |
        Where-Object { $_.Name -match '^(CDC_MYSQL|PG_CDC(16|17)?)_.*PASSWORD$' -and $_.Value } |
        ForEach-Object { $_.Value })
    $typeEvidenceDirectory = Join-Path $out 'type-evidence'
    New-Item -ItemType Directory -Path $typeEvidenceDirectory -Force | Out-Null
    Set-RunEnvironment 'CDC_QUALIFICATION_REPORT' $typePath
    Set-RunEnvironment 'CDC_QUALIFICATION_RECOVERY_REPORT' $recoveryPath
    Set-RunEnvironment 'CDC_TEST_ARTIFACT_DIR' $out
    Clear-RunEnvironment 'CDC_TYPE_QUALIFICATION_ARTIFACT_DIR'

    # The workspace run provides the complete offline matrix and regression
    # evidence. It never supplies live source/sink evidence.
    $offlineSuite = $suiteDefinitions | Where-Object { $_.id -eq 'offline-workspace' } | Select-Object -First 1
    if ($null -eq $offlineSuite) {
        $offlineSuite = [pscustomobject]@{
            id = 'offline-workspace'; mode = 'Offline'; category = 'offline'; args = @('test', '--workspace', '--locked')
            required_env = @(); required_for_live_qualified = $false; databases = @(); source_fixtures = @()
        }
    }
    Run-Suite $offlineSuite @() $true

    Set-RunEnvironment 'CDC_TYPE_QUALIFICATION_ARTIFACT_DIR' $typeEvidenceDirectory
    foreach ($suite in $suiteDefinitions | Where-Object { $_.mode -eq 'Live' -or $_.mode -eq 'Recovery' }) {
        $execute = ([string]$suite.mode -eq 'Recovery') -or $Live
        Run-Suite $suite (Add-DatabaseEnvironment $suite) $execute
    }

    $additionalTypeEvidenceImported = 0
    $externalTypeEvidencePath = $typeEvidenceDirectory
    foreach ($evidenceDirectory in $AdditionalTypeEvidenceDirectory) {
        $resolvedEvidenceDirectory = if ([IO.Path]::IsPathRooted($evidenceDirectory)) {
            [IO.Path]::GetFullPath($evidenceDirectory)
        } else {
            [IO.Path]::GetFullPath((Join-Path $root $evidenceDirectory))
        }
        if (-not (Test-Path -LiteralPath $resolvedEvidenceDirectory -PathType Container)) {
            throw "Additional type evidence directory does not exist: $evidenceDirectory"
        }
        foreach ($file in Get-ChildItem -LiteralPath $resolvedEvidenceDirectory -File -Filter '*.json' -Recurse) {
            $artifact = Get-Content -LiteralPath $file.FullName -Raw | ConvertFrom-Json
            if ($artifact.schema -ne 'cdc.type_qualification_evidence_report.v1') { continue }

            $destinationName = $file.Name
            $destinationPath = Join-Path $externalTypeEvidencePath $destinationName
            $collision = 0
            while (Test-Path -LiteralPath $destinationPath) {
                $collision++
                $destinationName = '{0}-import-{1}{2}' -f $file.BaseName, $collision, $file.Extension
                $destinationPath = Join-Path $externalTypeEvidencePath $destinationName
            }
            $artifact.artifact_path = [IO.Path]::GetRelativePath($root, $destinationPath).Replace('\', '/')
            $json = ConvertTo-Json -InputObject $artifact -Depth 64
            [IO.File]::WriteAllText($destinationPath, $json, [Text.UTF8Encoding]::new($false))
            $additionalTypeEvidenceImported++
        }
    }
    if ($additionalTypeEvidenceImported -gt 0) {
        Write-Output "Imported additional type evidence artifacts: $additionalTypeEvidenceImported"
    }

    if ($Live) {
        $v04ValidationDirectory = Join-Path $out ('type-evidence-v04-validation-' + [guid]::NewGuid().ToString('N'))
        New-Item -ItemType Directory -Path $v04ValidationDirectory -Force | Out-Null
        $versionBoundReceipts = 0
        foreach ($file in Get-ChildItem -LiteralPath $typeEvidenceDirectory -File -Filter '*.json') {
            $artifact = Get-Content -LiteralPath $file.FullName -Raw | ConvertFrom-Json
            if ($artifact.protocol_format -ne 'cdc.change-event-json.v0.4') { continue }
            $destinationPath = Join-Path $v04ValidationDirectory $file.Name
            $artifact.artifact_path = [IO.Path]::GetRelativePath($root, $destinationPath).Replace('\', '/')
            $json = ConvertTo-Json -InputObject $artifact -Depth 64
            [IO.File]::WriteAllText($destinationPath, $json, [Text.UTF8Encoding]::new($false))
            $versionBoundReceipts++
        }
        Write-Output "Version-bound v0.4 receipts for qualification validation: $versionBoundReceipts"
        Set-RunEnvironment 'CDC_TYPE_QUALIFICATION_ARTIFACT_DIR' $v04ValidationDirectory
        $typeEvidenceValidationSuite = [pscustomobject]@{
            id = 'type-inventory.live-sink-matrix-validation'
            mode = 'Offline'
            category = 'offline'
            args = @('test', '--locked', '-p', 'cdc-binlog-tail', '--test', 'qualification_matrix', 'v04_live_sink_matrix_imports_only_version_bound_receipts', '--', '--exact', '--nocapture', '--test-threads=1')
            required_env = @()
            required_for_live_qualified = $false
            databases = @()
            source_fixtures = @()
        }
        Run-Suite $typeEvidenceValidationSuite @() $true
        Set-RunEnvironment 'CDC_TYPE_QUALIFICATION_ARTIFACT_DIR' $typeEvidenceDirectory
    }

    $catalogTypeRouteAudit = Join-Path $PSScriptRoot 'audit-postgresql-type-routes.ps1'
    $catalogEvidenceDirectories = @((Join-Path $out 'type-evidence')) + @($AdditionalTypeEvidenceDirectory)
    $passedRouteSuiteIds = @($results | Where-Object {
        $_.category -eq 'route_smoke' -and $_.status -eq 'PASS'
    } | ForEach-Object { [string]$_.id })
    $passedRouteSuiteArtifacts = @($results | Where-Object {
        $_.category -eq 'route_smoke' -and $_.status -eq 'PASS'
    } | ForEach-Object {
        $suiteId = [string]$_.id
        @($_.evidence_artifacts) | ForEach-Object { "$suiteId|$_" }
    })
    $offlineWorkspaceResult = Get-SuiteResult 'offline-workspace'
    if ($null -ne $offlineWorkspaceResult -and $offlineWorkspaceResult.status -eq 'PASS') {
        $passedRouteSuiteIds += [string]$config.same_version_mysql_route_policy.offline_web_plan_suite_id
        $offlineWebPlanSuiteId = [string]$config.same_version_mysql_route_policy.offline_web_plan_suite_id
        $passedRouteSuiteArtifacts += @($offlineWorkspaceResult.evidence_artifacts | ForEach-Object {
            "$offlineWebPlanSuiteId|$_"
        })
    }
    $catalogRouteJson = & $catalogTypeRouteAudit `
        -EvidenceDirectory $catalogEvidenceDirectories `
        -PassedSuiteId $passedRouteSuiteIds `
        -OutputFile $catalogRoutePath
    $catalogRouteCoverage = $catalogRouteJson | ConvertFrom-Json
    Set-RunEnvironment 'CDC_PG_CATALOG_ROUTE_AUDIT' $catalogRoutePath

    $typeEvidenceReportSuite = [pscustomobject]@{
        id = 'type-inventory.live-evidence-report'
        mode = 'Offline'
        category = 'offline'
        args = @('test', '--locked', '-p', 'cdc-binlog-tail', '--test', 'qualification_matrix', 'type_inventory_live_evidence_report', '--', '--exact', '--nocapture', '--test-threads=1')
        required_env = @()
        required_for_live_qualified = $false
        databases = @()
        source_fixtures = @()
    }
    Run-Suite $typeEvidenceReportSuite @() $true

    $passwordScan = Protect-ReportArtifacts $out

    $offlineResult = Get-SuiteResult 'offline-workspace'
    $offlinePassed = $null -ne $offlineResult -and $offlineResult.status -eq 'PASS'
    $typeDocument = $null
    $types = if ($offlinePassed -and (Test-Path -LiteralPath $typePath)) {
        $typeDocument = Get-Content -LiteralPath $typePath -Raw | ConvertFrom-Json
        @($typeDocument.directions)
    } else { @() }
    $typeInventoryEvidence = if ($offlinePassed -and $null -ne $typeDocument) { $typeDocument.type_inventory } else { $null }
    $typeInventoryComplete = $null -ne $typeInventoryEvidence -and $typeInventoryEvidence.status -eq 'PASS'
    $recoveryEvidence = if ($offlinePassed -and (Test-Path -LiteralPath $recoveryPath)) {
        @(Get-Content -LiteralPath $recoveryPath -Raw | ConvertFrom-Json)
    } else { @() }

    $missing = [Collections.Generic.List[string]]::new()
    $directions = @(foreach ($source in $config.databases) {
        foreach ($sink in $config.databases) {
            $key = "$source->$sink"
            $type = @($types | Where-Object { $_.source -eq $source -and $_.sink -eq $sink })
            $recover = @($recoveryEvidence | Where-Object { $_.source -eq $source -and $_.sink -eq $sink })
            $unsupported = $source -in $config.unsupported -or $sink -in $config.unsupported
            $roleBlocked = $sink -in $config.source_only
            if ($null -ne $offlineResult -and $offlineResult.status -eq 'FAIL') {
                $offlineStatus = 'FAIL'
            } elseif ($type.Count -ne 1 -or $recover.Count -ne 1) {
                $missing.Add($key)
                $offlineStatus = 'MISSING_TEST'
            } elseif ($unsupported -and $type[0].offline -eq 'UNSUPPORTED' -and $recover[0].offline -eq 'UNSUPPORTED') {
                $offlineStatus = 'UNSUPPORTED'
            } elseif ($roleBlocked -and $type[0].offline -eq 'BLOCKED' -and $recover[0].offline -eq 'BLOCKED') {
                $offlineStatus = 'BLOCKED'
            } elseif (-not $unsupported -and $type[0].offline -eq 'PASS' -and $recover[0].offline -eq 'PASS') {
                $offlineStatus = 'PASS'
            } else {
                $missing.Add($key)
                $offlineStatus = 'MISSING_TEST'
            }

            $sourceSpec = $sourceSpecs | Where-Object { $_.database -eq $source } | Select-Object -First 1
            $sinkSpec = $sinkSpecs | Where-Object { $_.database -eq $sink } | Select-Object -First 1
            $sourceSuiteIds = @(Get-QualificationSourceSuiteIds $sourceSpec)
            $sourceEvidence = @($sourceSuiteIds | ForEach-Object { Get-SuiteResult $_ })
            $sourceEvidenceStatus = if ($sourceEvidence.Count -eq 0) {
                'REQUIRES_LIVE'
            } elseif (@($sourceEvidence | Where-Object status -eq 'FAIL').Count -gt 0) {
                'FAIL'
            } elseif (@($sourceEvidence | Where-Object status -ne 'PASS').Count -eq 0) {
                'PASS'
            } else {
                'REQUIRES_LIVE'
            }
            $sinkEvidence = if ($null -ne $sinkSpec) { Get-SuiteResult $sinkSpec.suite } else { $null }
            if ($unsupported) {
                $liveStatus = 'UNSUPPORTED'
                $liveReason = 'connector.not_implemented'
            } elseif ($roleBlocked) {
                $liveStatus = 'BLOCKED'
                $liveReason = 'sink_adapter_not_registered'
            } elseif ($sourceEvidenceStatus -eq 'FAIL' -or $sinkEvidence.status -eq 'FAIL') {
                $liveStatus = 'FAIL'
                $liveReason = 'source_or_sink_component_failed'
            } elseif ($sourceEvidenceStatus -ne 'PASS' -or $null -eq $sinkEvidence) {
                $liveStatus = 'REQUIRES_LIVE'
                $liveReason = 'source_or_sink_component_not_registered'
            } elseif ($sinkEvidence.status -eq 'PASS') {
                $liveStatus = 'PASS'
                $liveReason = 'source_and_sink_component_evidence'
            } else {
                $liveStatus = 'REQUIRES_LIVE'
                $liveReason = 'source_and_sink_component_evidence_incomplete'
            }
            $counts = [ordered]@{}
            $typeCases = if ($type.Count -eq 1) { @($type[0].cases) } else { @() }
            foreach ($level in @('EXACT', 'RANGE_CHECKED', 'EXPLICIT_CONVERSION', 'UNSUPPORTED/BLOCKED')) {
                $counts[$level] = @($typeCases | Where-Object qualification -eq $level).Count
            }
            $outcomes = if ($type.Count -eq 1) { $type[0].qualification_outcomes } else { $null }
            $qualificationEvidence = [ordered]@{
                'Native Equivalent' = [ordered]@{
                    status = if ($null -ne $outcomes -and $outcomes.'Native Equivalent' -gt 0) { 'PASS' } else { 'BLOCKED' }
                    cases = if ($null -ne $outcomes) { $outcomes.'Native Equivalent' } else { 0 }
                }
                'Value Preserved' = [ordered]@{
                    status = if ($null -ne $outcomes -and $outcomes.'Value Preserved' -gt 0) { 'PASS' } else { 'BLOCKED' }
                    cases = if ($null -ne $outcomes) { $outcomes.'Value Preserved' } else { 0 }
                }
                'Explicit Conversion' = [ordered]@{
                    status = if ($null -ne $outcomes -and $outcomes.'Explicit Conversion' -gt 0) { 'PASS' } else { 'BLOCKED' }
                    cases = if ($null -ne $outcomes) { $outcomes.'Explicit Conversion' } else { 0 }
                }
                UNSUPPORTED = [ordered]@{
                    status = if ($null -ne $outcomes -and $outcomes.UNSUPPORTED -gt 0) { 'UNSUPPORTED' } else { 'PASS' }
                    cases = if ($null -ne $outcomes) { $outcomes.UNSUPPORTED } else { 0 }
                }
                BLOCKED = [ordered]@{
                    status = if ($null -ne $outcomes -and $outcomes.BLOCKED -gt 0) { 'BLOCKED' } else { 'PASS' }
                    cases = if ($null -ne $outcomes) { $outcomes.BLOCKED } else { 0 }
                }
                REQUIRES_LIVE = [ordered]@{
                    status = $liveStatus
                    source_suite = if ($null -ne $sourceSpec) { $sourceSpec.suite } else { $null }
                    sink_suite = if ($null -ne $sinkSpec) { $sinkSpec.suite } else { $null }
                }
                FAIL = [ordered]@{
                    status = if ($offlineStatus -eq 'FAIL' -or $liveStatus -eq 'FAIL') { 'FAIL' } else { 'PASS' }
                    offline = $offlineStatus
                    live = $liveStatus
                }
            }
            [pscustomobject]@{
                source = $source
                sink = $sink
                offline = $offlineStatus
                live = $liveStatus
                live_reason = $liveReason
                live_evidence = if ($unsupported) { @() } else {
                    @([ordered]@{
                        source_suites = $sourceSuiteIds
                        sink_suites = @([string]$sinkSpec.suite) + @($sinkSpec.additional_suites)
                    })
                }
                qualification_counts = $counts
                qualification_outcomes = $outcomes
                qualification_evidence = $qualificationEvidence
                cases = $typeCases
                recovery = @($recover)
            }
        }
    })

    $passedOfflineDirections = @($directions | Where-Object offline -eq 'PASS' | ForEach-Object {
        "$($_.source)>$($_.sink)"
    })
    $mysqlTypeRouteAudit = Join-Path $PSScriptRoot 'audit-mysql-type-routes.ps1'
    $mysqlRouteJson = & $mysqlTypeRouteAudit `
        -EvidenceDirectory $catalogEvidenceDirectories `
        -PassedSuiteId $passedRouteSuiteIds `
        -PassedSuiteArtifact $passedRouteSuiteArtifacts `
        -OfflineDirection $passedOfflineDirections `
        -OutputFile $mysqlRoutePath
    $mysqlRouteCoverage = $mysqlRouteJson | ConvertFrom-Json

    $sourceQualification = @($sourceSpecs | ForEach-Object {
        $spec = $_
        $suiteIds = @(Get-QualificationSourceSuiteIds $spec)
        $suiteEvidence = @($suiteIds | ForEach-Object {
            $suiteId = [string]$_
            $result = Get-SuiteResult $suiteId
            [ordered]@{
                suite = $suiteId
                status = if ($null -ne $result) { $result.status } else { 'REQUIRES_LIVE' }
                log = if ($null -ne $result) { $result.log } else { $null }
                reason = if ($null -ne $result) { $null } else { 'live_suite_not_registered' }
            }
        })
        $statuses = @($suiteEvidence | ForEach-Object { [string]$_.status })
        $status = if ($statuses -contains 'FAIL') {
            'FAIL'
        } elseif ($statuses.Count -gt 0 -and @($statuses | Where-Object { $_ -ne 'PASS' }).Count -eq 0) {
            'PASS'
        } else {
            'REQUIRES_LIVE'
        }
        [ordered]@{
            database = $spec.database
            suite = $spec.suite
            additional_suites = @($spec.additional_suites)
            suites = $suiteEvidence
            status = $status
            log = if ($suiteEvidence.Count -gt 0) { $suiteEvidence[0].log } else { $null }
            reason = if ($status -eq 'REQUIRES_LIVE') { 'one_or_more_live_source_suites_not_registered' } else { $null }
            evidence_scope = 'live_source_adapter_and_native_type_fixtures'
        }
    })
    $sinkQualification = @($sinkSpecs | ForEach-Object {
        $spec = $_
        $suiteIds = @([string]$spec.suite)
        if ($null -ne $spec.additional_suites) {
            $suiteIds += @($spec.additional_suites | ForEach-Object { [string]$_ })
        }
        $suiteEvidence = @($suiteIds | ForEach-Object {
            $suiteId = [string]$_
            $result = Get-SuiteResult $suiteId
            [ordered]@{
                suite = $suiteId
                status = if ($null -ne $result) { $result.status } else { 'REQUIRES_LIVE' }
                log = if ($null -ne $result) { $result.log } else { $null }
                reason = if ($null -ne $result) { $null } else { 'live_suite_not_registered' }
            }
        })
        $suiteStatuses = @($suiteEvidence | ForEach-Object { [string]$_.status })
        $status = if ($suiteStatuses -contains 'FAIL') {
            'FAIL'
        } elseif ($suiteStatuses.Count -gt 0 -and @($suiteStatuses | Where-Object { $_ -ne 'PASS' }).Count -eq 0) {
            'PASS'
        } else {
            'REQUIRES_LIVE'
        }
        $suite = $suiteDefinitions | Where-Object { $_.id -eq $spec.suite } | Select-Object -First 1
        [ordered]@{
            database = $spec.database
            suite = $spec.suite
            additional_suites = @($spec.additional_suites)
            suites = $suiteEvidence
            status = $status
            source_fixtures = if ($null -ne $suite -and @(Get-SourceFixtureList $suite).Count -gt 0) {
                @(Get-SourceFixtureList $suite)
            } else {
                @($roster)
            }
            log = if ($suiteEvidence.Count -gt 0) { $suiteEvidence[0].log } else { $null }
            reason = if ($status -eq 'REQUIRES_LIVE') { 'one_or_more_live_sink_suites_not_registered' } else { $null }
            evidence_scope = 'live_sink_adapter'
        }
    })
    $transactionRecovery = @($config.live_qualification.transaction_recovery | ForEach-Object {
        $result = Get-SuiteResult $_
        [ordered]@{
            suite = $_
            status = if ($null -ne $result) { $result.status } else { 'REQUIRES_LIVE' }
            log = if ($null -ne $result) { $result.log } else { $null }
            evidence_scope = 'registered_transaction_recovery_suite'
        }
    })
    $capabilityInvalidation = @($capabilityInvalidationSpecs | ForEach-Object {
        $suiteId = $_
        $result = Get-SuiteResult $suiteId
        $suite = $suiteDefinitions | Where-Object { $_.id -eq $suiteId } | Select-Object -First 1
        [ordered]@{
            suite = $suiteId
            databases = @($suite.databases)
            status = if ($null -ne $result) { $result.status } else { 'REQUIRES_LIVE' }
            log = if ($null -ne $result) { $result.log } else { $null }
            reason = if ($null -ne $result) { $null } else { 'live_suite_not_registered' }
            evidence_scope = 'live_capability_invalidation'
        }
    })
    $routeSmoke = @($config.live_qualification.route_smoke | ForEach-Object {
        $result = Get-SuiteResult $_
        [ordered]@{
            suite = $_
            status = if ($null -ne $result) { $result.status } else { 'REQUIRES_LIVE' }
            log = if ($null -ne $result) { $result.log } else { $null }
            evidence_scope = 'representative_end_to_end_route'
        }
    })
    $webPreviewReceipts = @(Get-ChildItem -LiteralPath $typeEvidenceDirectory -File -Filter 'v04-web-preview-*.json' | ForEach-Object {
        $receipt = Get-Content -LiteralPath $_.FullName -Raw | ConvertFrom-Json
        if ($receipt.schema -ne 'cdc.v04-web-preview-receipt.v1') { return }
        [pscustomobject]@{ path = $_.Name; receipt = $receipt }
    })
    $webPreview = @($webPreviewSpecs | ForEach-Object {
        $suiteId = [string]$_
        Get-V04WebPreviewRouteResult -SuiteId $suiteId -SuiteResult (Get-SuiteResult $suiteId) -Receipts $webPreviewReceipts
    })

    $sourceQualified = $sourceQualification.Count -eq 6 -and @($sourceQualification | Where-Object status -ne 'PASS').Count -eq 0
    $sinkQualified = $sinkQualification.Count -eq 6 -and @($sinkQualification | Where-Object status -ne 'PASS').Count -eq 0
    $transactionRecoveryQualified = $transactionRecovery.Count -gt 0 -and @($transactionRecovery | Where-Object status -ne 'PASS').Count -eq 0
    $capabilityInvalidationQualified = $capabilityInvalidation.Count -gt 0 -and @($capabilityInvalidation | Where-Object status -ne 'PASS').Count -eq 0
    $routeSmokeQualified = $routeSmoke.Count -gt 0 -and @($routeSmoke | Where-Object status -ne 'PASS').Count -eq 0
    $webPreviewQualified = $webPreview.Count -eq $webPreviewSpecs.Count -and
        @($webPreview | Where-Object status -ne 'PASS').Count -eq 0
    $liveQualified = $sourceQualified -and $sinkQualified -and $transactionRecoveryQualified -and $capabilityInvalidationQualified

    ([ordered]@{
        schema = 'cdc.qualification-live-source.v1'
        qualified = $sourceQualified
        components = $sourceQualification
    } | ConvertTo-Json -Depth 20) | Set-Content -LiteralPath $sourcePath -Encoding UTF8
    ([ordered]@{
        schema = 'cdc.qualification-live-sink.v1'
        qualified = $sinkQualified
        source_fixture_roster = $roster
        components = $sinkQualification
    } | ConvertTo-Json -Depth 20) | Set-Content -LiteralPath $sinkPath -Encoding UTF8
    ([ordered]@{
        schema = 'cdc.qualification-transaction-recovery.v1'
        qualified = $transactionRecoveryQualified
        components = $transactionRecovery
    } | ConvertTo-Json -Depth 20) | Set-Content -LiteralPath $transactionRecoveryPath -Encoding UTF8
    ([ordered]@{
        schema = 'cdc.qualification-capability-invalidation.v1'
        qualified = $capabilityInvalidationQualified
        components = $capabilityInvalidation
    } | ConvertTo-Json -Depth 20) | Set-Content -LiteralPath $capabilityInvalidationPath -Encoding UTF8
    ([ordered]@{
        schema = 'cdc.qualification-route-smoke.v1'
        qualified = $routeSmokeQualified
        components = $routeSmoke
    } | ConvertTo-Json -Depth 20) | Set-Content -LiteralPath $routePath -Encoding UTF8
    ([ordered]@{
        schema = 'cdc.qualification-v04-web-preview.v1'
        qualified = $webPreviewQualified
        components = $webPreview
    } | ConvertTo-Json -Depth 20) | Set-Content -LiteralPath $webPreviewPath -Encoding UTF8

    $added = @()
    $expectedAdditional = 0
    $baselineFailed = $false
    if ($BaselineFile) {
        $baseline = Get-Content -LiteralPath $BaselineFile -Raw | ConvertFrom-Json
        $oldIds = @($baseline.databases)
        if (-not $oldIds.Count -or @($oldIds | Select-Object -Unique).Count -ne $oldIds.Count) {
            throw 'Baseline must declare unique database identities.'
        }
        foreach ($oldSource in $oldIds) {
            foreach ($oldSink in $oldIds) {
                if ($oldSource -notin $config.databases -or $oldSink -notin $config.databases) {
                    $missing.Add("$oldSource->$oldSink")
                }
            }
        }
        $newIds = @($config.databases | Where-Object { $_ -notin $oldIds })
        $expectedAdditional = 2 * $oldIds.Count * $newIds.Count + $newIds.Count * $newIds.Count
        $added = @($directions | Where-Object { $_.source -in $newIds -or $_.sink -in $newIds } | ForEach-Object {
            "$($_.source)->$($_.sink)"
        })
        if ($added.Count -ne $expectedAdditional) { $baselineFailed = $true }
    }

    $offlineSuccess = $offlinePassed -and $missing.Count -eq 0
    $suiteFailures = @($results | Where-Object status -eq 'FAIL')
    $requiredLiveSuiteIds = @($suiteDefinitions | Where-Object { [bool]$_.required_for_live_qualified } | ForEach-Object { [string]$_.id })
    $requiredLiveSuiteResults = @($requiredLiveSuiteIds | ForEach-Object {
        $id = $_
        $result = Get-SuiteResult $id
        [pscustomobject]@{ id = $id; status = if ($null -ne $result) { [string]$result.status } else { 'REQUIRES_LIVE' } }
    })
    $requiredLiveSuitesQualified = $requiredLiveSuiteResults.Count -gt 0 -and
        @($requiredLiveSuiteResults | Where-Object status -ne 'PASS').Count -eq 0
    $failed = $baselineFailed -or $missing.Count -gt 0 -or $suiteFailures.Count -gt 0 -or $passwordScan.matches_redacted -gt 0
    $userConfigurableTargetPathsQualified = $typeInventoryComplete -and
        (Test-UserConfigurableTargetPaths -TypeInventory $typeInventoryEvidence -MysqlRouteCoverage $mysqlRouteCoverage)
    $allTypesLiveQualified = $offlineSuccess -and $typeInventoryComplete -and $liveQualified -and
        $routeSmokeQualified -and $webPreviewQualified -and $requiredLiveSuitesQualified -and
        $catalogRouteCoverage.qualified -and $mysqlRouteCoverage.qualified -and
        $userConfigurableTargetPathsQualified
    if ($Live -and -not $allTypesLiveQualified) { $failed = $true }
    $success = -not $failed
    $report = [ordered]@{
        schema = 'cdc.qualification.v2'
        matrix_semantics = [ordered]@{
            offline_direction_matrix = 'six_by_six_planning_and_type_qualification'
            live_qualification = 'six_source_adapters_plus_six_sink_adapters_plus_real_driver_transaction_recovery_required'
            route_smoke = 'registered representative live Web routes; all PostgreSQL catalog type routes and MySQL cross-version routes have route receipts; identical-version MySQL adapter components may compose without claiming Web end-to-end execution, but final all-types qualification still requires per-type Web plan receipts'
            v04_web_preview = '20 named field-preview routes: 15 MySQL-source cross-version routes, all three PostgreSQL sources to PostgreSQL 15, and two further PostgreSQL-source routes'
            live_database_to_database_links = $false
        }
        databases = @($config.databases)
        implemented = @($config.implemented)
        unsupported = @($config.unsupported)
        success = $success
        offline_success = $offlineSuccess
        type_inventory_complete = $typeInventoryComplete
        user_configurable_target_paths_qualified = $userConfigurableTargetPathsQualified
        type_inventory = $typeInventoryEvidence
        all_types_live_qualified = $allTypesLiveQualified
        live_qualified = $liveQualified
        source_qualified = $sourceQualified
        sink_qualified = $sinkQualified
        transaction_recovery_qualified = $transactionRecoveryQualified
        capability_invalidation_qualified = $capabilityInvalidationQualified
        route_smoke_qualified = $routeSmokeQualified
        v04_web_preview_qualified = $webPreviewQualified
        required_live_suites_qualified = $requiredLiveSuitesQualified
        required_live_suite_results = $requiredLiveSuiteResults
        postgresql_catalog_type_routes_qualified = [bool]$catalogRouteCoverage.qualified
        postgresql_catalog_type_routes = 'postgresql-catalog-type-routes.json'
        mysql_native_type_routes_qualified = [bool]$mysqlRouteCoverage.qualified
        mysql_native_type_routes = 'mysql-native-type-routes.json'
        live_evidence_files = [ordered]@{
            source = 'live-source.json'
            sink = 'live-sink.json'
            transaction_recovery = 'transaction-recovery.json'
            capability_invalidation = 'live-capability-invalidation.json'
            route_smoke = 'route-smoke.json'
            v04_web_preview = 'v04-web-preview.json'
        }
        source_qualification = $sourceQualification
        sink_qualification = $sinkQualification
        transaction_recovery = $transactionRecovery
        capability_invalidation = $capabilityInvalidation
        route_smoke = $routeSmoke
        v04_web_preview = $webPreview
        postgresql_catalog_type_route_coverage = $catalogRouteCoverage
        mysql_native_type_route_coverage = $mysqlRouteCoverage
        directions = $directions
        missing_directions = @($missing.ToArray())
        added_directions = $added
        expected_additional_directions = $expectedAdditional
        password_scan = $passwordScan
        suites = @($results.ToArray())
    }
    $report.summary_digest = Get-StableReportDigest $report
    $report | ConvertTo-Json -Depth 40 | Set-Content -LiteralPath $summaryPath -Encoding UTF8

    $summaryScan = Protect-ReportArtifacts $out
    $report.password_scan.files_scanned = $summaryScan.files_scanned
    if ($summaryScan.matches_redacted -gt 0) {
        $failed = $true
        $report = Redact-ReportObject $report
        $report.password_scan.status = 'FAIL'
        $report.password_scan.matches_redacted += $summaryScan.matches_redacted
        $report.success = $false
    }
    $report.summary_digest = Get-StableReportDigest $report
    $report | ConvertTo-Json -Depth 40 | Set-Content -LiteralPath $summaryPath -Encoding UTF8

    Write-Output 'Source -> Sink | Offline | Live | EXACT/RANGE_CHECKED/EXPLICIT_CONVERSION/UNSUPPORTED_BLOCKED'
    foreach ($row in $directions) {
        Write-Output ("{0} -> {1} | {2} | {3} | {4}/{5}/{6}/{7}" -f `
            $row.source, $row.sink, $row.offline, $row.live,
            $row.qualification_counts.EXACT,
            $row.qualification_counts.RANGE_CHECKED,
            $row.qualification_counts.EXPLICIT_CONVERSION,
            $row.qualification_counts.'UNSUPPORTED/BLOCKED')
    }
    Write-Output "Live source qualified: $sourceQualified"
    Write-Output "Live sink qualified: $sinkQualified"
    Write-Output "Transaction recovery qualified: $transactionRecoveryQualified"
    Write-Output "Capability invalidation qualified: $capabilityInvalidationQualified"
    Write-Output "Route smoke qualified: $routeSmokeQualified"
    Write-Output "v0.4 Web preview qualified: $webPreviewQualified"
    Write-Output "Live qualified: $liveQualified"
    Write-Output "All types live qualified: $allTypesLiveQualified"
    if ($null -ne $typeInventoryEvidence) {
        Write-Output "Native type inventory: $($typeInventoryEvidence.status)"
        Write-Output "Native types: $($typeInventoryEvidence.native_type_count); source declarations: $($typeInventoryEvidence.source_declaration_count); source mapping gaps: $($typeInventoryEvidence.source_mapping_gaps)"
        Write-Output "Types without a qualification fixture: $($typeInventoryEvidence.types_without_qualification_fixture)"
        if ($null -ne $typeInventoryEvidence.per_type_web_sink_total_pairs) {
            $webTotal = [int]$typeInventoryEvidence.per_type_web_sink_total_pairs
            $webGaps = [int]$typeInventoryEvidence.per_type_web_sink_plan_gaps
            Write-Output "Per-type live Web plans: $($webTotal - $webGaps)/$webTotal"
            Write-Output "Per-type same-version MySQL component-composed routes: $($typeInventoryEvidence.per_type_component_composed_route_pairs)"
            Write-Output "Per-type route qualification gaps: $($typeInventoryEvidence.per_type_route_qualification_gaps)"
        }
    } else {
        Write-Output 'Native type inventory: MISSING_TEST'
    }
    Write-Output "Missing directions: $($missing.Count)"
    Write-Output "Report: $summaryPath"
    if ($failed) { exit 1 }
} finally {
    Pop-Location
    foreach ($name in $previous.Keys) {
        [Environment]::SetEnvironmentVariable($name, $previous[$name], 'Process')
    }
}
