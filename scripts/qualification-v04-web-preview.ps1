function Get-V04WebPreviewRouteResult {
    param(
        [Parameter(Mandatory)][string]$SuiteId,
        [AllowNull()]$SuiteResult,
        [object[]]$Receipts = @()
    )

    if ($SuiteId -notmatch '^(mysql_(5_7|8_0|8_4)|postgresql_(15|16|17))\.v04_web_preview_to_(mysql_(5_7|8_0|8_4)|postgresql_(15|16|17))$') {
        throw "Invalid v0.4 Web preview route ID: $SuiteId"
    }
    $expectedSource = [string]$Matches[1]
    $expectedSink = [string]$Matches[4]
    $expectedSinkVersion = $expectedSink.Substring($expectedSink.IndexOf('_') + 1).Replace('_', '.')
    $expectedReceiptCount = if ($expectedSource.StartsWith('postgresql_')) { 4 } else { 1 }
    $routeReceipts = @($Receipts | Where-Object { $_.receipt.suite_id -eq $SuiteId })
    $fields = @($routeReceipts | ForEach-Object { $_.receipt.fields })
    $invalidReceipts = @($routeReceipts | Where-Object {
        $_.receipt.api -ne 'POST /api/compatibility/preview' -or
        $_.receipt.source_connector_id -ne $expectedSource -or
        $_.receipt.sink_connector_id -ne $expectedSink -or
        [int]$_.receipt.source_catalog_field_count -ne @($_.receipt.fields).Count -or
        @($_.receipt.fields | Group-Object column | Where-Object Count -gt 1).Count -gt 0
    })
    $invalidFields = @($fields | Where-Object {
        @($_.source_type_ids).Count -eq 0 -or
        $_.assessment.qualified -ne $true -or
        $_.assessment.recommendation.target.kind -ne ($expectedSink -split '_')[0] -or
        $_.assessment.recommendation.target.version -ne $expectedSinkVersion -or
        $_.assessment.recommendation.source_definition_fingerprint.Length -ne 64 -or
        $_.assessment.recommendation.source_definition_fingerprint -ne $_.expected_source_definition_fingerprint -or
        $_.assessment.recommendation.source_column -ne $_.column -or
        [string]::IsNullOrWhiteSpace([string]$_.assessment.recommendation.native_declaration) -or
        [string]::IsNullOrWhiteSpace([string]$_.observed_native_type) -or
        $_.assessment.observed_native_type -ne $_.observed_native_type -or
        $_.assessment.recommendation.representation -notin @('NATIVE', 'LOGICAL_CARRIER', 'SOURCE_REPRESENTATION_CARRIER')
    })
    $status = if ($null -eq $SuiteResult) { 'REQUIRES_LIVE' } elseif ($SuiteResult.status -ne 'PASS') {
        [string]$SuiteResult.status
    } elseif ($routeReceipts.Count -ne $expectedReceiptCount -or $fields.Count -eq 0 -or
        $invalidReceipts.Count -gt 0 -or $invalidFields.Count -gt 0 -or
        ($expectedSource.StartsWith('mysql_') -and $fields.Count -ne 38)) {
        'FAIL'
    } else { 'PASS' }
    [ordered]@{
        suite = $SuiteId
        status = $status
        field_count = $fields.Count
        receipt_count = $routeReceipts.Count
        receipt_files = @($routeReceipts | ForEach-Object { $_.path })
        log = if ($null -ne $SuiteResult) { $SuiteResult.log } else { $null }
        evidence_scope = 'v04_web_field_preview'
    }
}
