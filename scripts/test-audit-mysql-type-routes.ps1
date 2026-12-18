[CmdletBinding()]
param()

$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'path-helpers.ps1')
$workspaceRoot = Split-Path -Parent $PSScriptRoot
$allowedRoot = [IO.Path]::GetFullPath((Join-Path $workspaceRoot 'target/qualification-audit-tests'))
$runDirectory = Join-Path $allowedRoot ([guid]::NewGuid().ToString('N'))
$evidenceDirectory = Join-Path $runDirectory 'type-evidence'
$audit = Join-Path $PSScriptRoot 'audit-mysql-type-routes.ps1'

function Assert-True([bool]$Condition, [string]$Message) {
    if (-not $Condition) { throw $Message }
}

function Write-Evidence([string]$Name, [object]$Report) {
    $path = Join-Path $evidenceDirectory $Name
    [IO.File]::WriteAllText($path, (ConvertTo-Json -InputObject $Report -Depth 8), [Text.UTF8Encoding]::new($false))
}

try {
    New-Item -ItemType Directory -Path $evidenceDirectory -Force | Out-Null
    foreach ($version in @('5_7', '8_0', '8_4')) {
        $connector = "mysql_$version"
        $sourceAxes = @('source.protocol_capture', 'source.change_event', 'source.semantic_codec', 'source.live')
        $sinkAxes = @('sink.offline', 'sink.live')
        Write-Evidence "$connector-source.json" ([ordered]@{
            schema = 'cdc.type_qualification_evidence_report.v1'
            suite_id = "$connector.all_types_capture"
            evidence = @($sourceAxes | ForEach-Object {
                [ordered]@{ source_connector_id = $connector; sink_connector_id = $null; type_id = 'mysql.bigint'; axis = $_; status = 'PASS' }
            })
        })
        Write-Evidence "$connector-sink.json" ([ordered]@{
            schema = 'cdc.type_qualification_evidence_report.v1'
            suite_id = "$connector.all_types_to_$version"
            evidence = @($sinkAxes | ForEach-Object {
                [ordered]@{ source_connector_id = $connector; sink_connector_id = $connector; type_id = 'mysql.bigint'; axis = $_; status = 'PASS' }
            })
        })
    }

    Write-Evidence 'mysql57-to-postgresql15-sink.json' ([ordered]@{
        schema = 'cdc.type_qualification_evidence_report.v1'
        suite_id = 'mysql_5_7.all_types_to_postgresql_15'
        evidence = @('sink.offline', 'sink.live' | ForEach-Object {
            [ordered]@{
                source_connector_id = 'mysql_5_7'
                sink_connector_id = 'postgresql_15'
                type_id = 'mysql.bigint'
                axis = $_
                status = 'PASS'
            }
        })
    })
    Write-Evidence 'mysql57-to-postgresql15-web.json' ([ordered]@{
        schema = 'cdc.type_qualification_evidence_report.v1'
        suite_id = 'web_ui.mysql_5_7_all_native_types_to_postgresql_15_live'
        evidence = @([ordered]@{
            source_connector_id = 'mysql_5_7'
            sink_connector_id = 'postgresql_15'
            type_id = 'mysql.bigint'
            axis = 'web.plan'
            status = 'PASS'
        })
    })
    Write-Evidence 'mysql57-self-web-plan.json' ([ordered]@{
        schema = 'cdc.type_qualification_evidence_report.v1'
        suite_id = 'web_ui.mysql_self_route_plan_matrix_offline'
        evidence = @([ordered]@{
            source_connector_id = 'mysql_5_7'
            sink_connector_id = 'mysql_5_7'
            type_id = 'mysql.bigint'
            axis = 'web.plan'
            status = 'PASS'
            verification = 'web_ui.registry_plan_matrix'
            preview_status = 'COMPATIBLE'
            plan_digest = 'a' * 64
            target_probe_digest = 'b' * 64
            selected_rule_id = 'mysql.logical-value-json'
            target_storage_mode = 'logical_value_json_carrier'
            risk_confirmation_required = $true
            risk_confirmation_verified = $true
        })
    })

    $withoutDirections = (& $audit -EvidenceDirectory $evidenceDirectory) | ConvertFrom-Json
    $selfRoutes = @($withoutDirections.routes | Where-Object { $_.source -eq $_.sink -and $_.source -match '^mysql_' })
    Assert-True ($selfRoutes.Count -eq 3) 'The fixture must expose three same-version MySQL routes.'
    Assert-True (@($selfRoutes | Where-Object component_composition_qualified).Count -eq 0) 'A self route cannot qualify without offline direction evidence.'

    $offlineDirections = @(
        'mysql_5_7>mysql_5_7', 'mysql_8_0>mysql_8_0', 'mysql_8_4>mysql_8_4',
        'mysql_5_7>postgresql_15'
    )
    $legacyWeb = (& $audit -EvidenceDirectory $evidenceDirectory `
        -PassedSuiteId @('mysql_5_7.web_all_native_types_to_postgresql_15') `
        -OfflineDirection $offlineDirections) | ConvertFrom-Json
    $legacyRoute = @($legacyWeb.routes | Where-Object {
        $_.source -eq 'mysql_5_7' -and $_.sink -eq 'postgresql_15'
    })
    Assert-True ($legacyRoute.Count -eq 1 -and -not $legacyRoute[0].live_web_e2e_qualified) `
        'A passing suite and an unversioned Web receipt cannot qualify a v0.4 route.'

    $webFile = Join-Path $evidenceDirectory 'mysql57-to-postgresql15-web.json'
    $webRunId = 'v04-web-route-test'
    Write-Evidence 'mysql57-to-postgresql15-web.json' ([ordered]@{
        schema = 'cdc.type_qualification_evidence_report.v1'
        run_id = $webRunId
        suite_id = 'web_ui.mysql_5_7_all_native_types_to_postgresql_15_live'
        artifact_path = (Get-RepoRelativePath $workspaceRoot $webFile).Replace('\', '/')
        evidence = @([ordered]@{
            source_connector_id = 'mysql_5_7'
            sink_connector_id = 'postgresql_15'
            type_id = 'mysql.bigint'
            axis = 'web.plan'
            status = 'PASS'
            run_id = $webRunId
            protocol_format = 'cdc.change-event-json.v0.4'
            conversion_contract = 'cdc.type-conversion.v1'
            plan_version = 'cdc.task-plan.v0.4'
            source_definition_fingerprint = 'c' * 64
            sink_rule_version = 'postgresql-15.sink-v04-native.v1'
            verification = 'web_ui.preview_save_start_gate'
            preview_status = 'COMPATIBLE'
            save_status = 'PASS'
            start_gate_status = 'PASS'
            plan_digest = 'a' * 64
            target_probe_digest = 'b' * 64
            selected_rule_id = 'postgresql15.native.exact'
            target_storage_mode = 'native_target_column'
            risk_confirmation_required = $false
            risk_confirmation_verified = $false
        })
    })
    $unboundWeb = (& $audit -EvidenceDirectory $evidenceDirectory `
        -PassedSuiteId @('mysql_5_7.web_all_native_types_to_postgresql_15') `
        -OfflineDirection $offlineDirections) | ConvertFrom-Json
    $unboundRoute = @($unboundWeb.routes | Where-Object {
        $_.source -eq 'mysql_5_7' -and $_.sink -eq 'postgresql_15'
    })
    Assert-True ($unboundRoute.Count -eq 1 -and -not $unboundRoute[0].live_web_e2e_qualified) `
        'A passing route suite must not adopt an unbound Web receipt from another run.'
    $wrongArtifact = (& $audit -EvidenceDirectory $evidenceDirectory `
        -PassedSuiteId @('mysql_5_7.web_all_native_types_to_postgresql_15') `
        -PassedSuiteArtifact @('mysql_5_7.web_all_native_types_to_postgresql_15|data/old-web-receipt.json') `
        -OfflineDirection $offlineDirections) | ConvertFrom-Json
    $wrongArtifactRoute = @($wrongArtifact.routes | Where-Object {
        $_.source -eq 'mysql_5_7' -and $_.sink -eq 'postgresql_15'
    })
    Assert-True ($wrongArtifactRoute.Count -eq 1 -and -not $wrongArtifactRoute[0].live_web_e2e_qualified) `
        'A route suite must bind the exact Web receipt artifact generated by its run.'
    $unboundOfflineFile = Join-Path $evidenceDirectory 'mysql57-self-v04-web-plan.json'
    $unboundOffline = Get-Content -LiteralPath $webFile -Raw | ConvertFrom-Json
    $unboundOffline.suite_id = 'web_ui.mysql_self_route_plan_matrix_offline'
    $unboundOffline.artifact_path = (Get-RepoRelativePath $workspaceRoot $unboundOfflineFile).Replace('\', '/')
    $unboundOffline.evidence[0].sink_connector_id = 'mysql_5_7'
    $unboundOffline.evidence[0].sink_rule_version = 'mysql-5.7.sink-v04-native.v1'
    Write-Evidence 'mysql57-self-v04-web-plan.json' $unboundOffline
    $withDirections = (& $audit -EvidenceDirectory $evidenceDirectory `
        -PassedSuiteId @(
            'mysql_5_7.web_all_native_types_to_postgresql_15',
            'web_ui.mysql_self_route_plan_matrix_offline'
        ) `
        -PassedSuiteArtifact @('mysql_5_7.web_all_native_types_to_postgresql_15|' + (Get-RepoRelativePath $workspaceRoot $webFile).Replace('\', '/')) `
        -OfflineDirection $offlineDirections) | ConvertFrom-Json
    $selfRoutes = @($withDirections.routes | Where-Object { $_.source -eq $_.sink -and $_.source -match '^mysql_' })
    Assert-True ($selfRoutes.Count -eq 3) 'All three same-version MySQL routes must be reported.'
    Assert-True (@($selfRoutes | Where-Object { $_.verification_mode -eq 'COMPONENTS_COMPOSED_MYSQL_SELF_ROUTE' -and $_.component_composition_qualified -and $_.offline_direction_passed }).Count -eq 3) 'Offline route evidence must qualify all three self routes through component composition.'
    Assert-True ($withDirections.component_composed_route_count -eq 3) 'The report must count three component-composed routes.'
    Assert-True ($withDirections.live_web_e2e_route_count -eq 1) 'Only a passing route with a run-bound Web receipt may be counted as live Web E2E.'
    $mysqlToPostgres = @($withDirections.routes | Where-Object {
        $_.source -eq 'mysql_5_7' -and $_.sink -eq 'postgresql_15'
    })
    Assert-True ($mysqlToPostgres.Count -eq 1) 'The MySQL 5.7 → PostgreSQL 15 route must be reported.'
    Assert-True ($mysqlToPostgres[0].live_web_e2e_qualified -and $mysqlToPostgres[0].web_plan_type_count -eq 1) 'A passing PostgreSQL-target Web plan receipt using the live suite identity must qualify its source type.'
    $mysqlSelfRoute = @($withDirections.routes | Where-Object {
        $_.source -eq 'mysql_5_7' -and $_.sink -eq 'mysql_5_7'
    })
    Assert-True ($mysqlSelfRoute.Count -eq 1 -and $mysqlSelfRoute[0].web_plan_type_count -eq 0) 'Neither a registry-only plan nor an unbound v0.4 offline receipt may complete the Web plan count.'
    Assert-True (-not $mysqlSelfRoute[0].live_web_e2e_qualified -and $mysqlSelfRoute[0].component_composition_qualified) 'Offline Web planning must not be reported as a live end-to-end route.'
    Assert-True (-not $withDirections.qualified) 'Missing cross-version route receipts must keep the overall audit incomplete.'
    Write-Output 'PASS: offline directions qualify three MySQL self routes through component evidence without claiming Web E2E.'
} finally {
    $resolvedRunDirectory = [IO.Path]::GetFullPath($runDirectory)
    if (-not $resolvedRunDirectory.StartsWith($allowedRoot + [IO.Path]::DirectorySeparatorChar, [StringComparison]::OrdinalIgnoreCase)) {
        throw "Refusing to remove test output outside $allowedRoot"
    }
    if (Test-Path -LiteralPath $resolvedRunDirectory) {
        Remove-Item -LiteralPath $resolvedRunDirectory -Recurse -Force
    }
}
