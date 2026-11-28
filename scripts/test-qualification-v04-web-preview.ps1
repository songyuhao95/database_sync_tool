$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'qualification-v04-web-preview.ps1')

function New-ReceiptField([string]$Column, [string]$Kind, [string]$Version) {
    [pscustomobject]@{
        column = $Column
        source_type_ids = @('mysql:8.0:INT')
        expected_source_definition_fingerprint = ('a' * 64)
        observed_native_type = 'int'
        assessment = [pscustomobject]@{
            qualified = $true
            observed_native_type = 'int'
            recommendation = [pscustomobject]@{
                target = [pscustomobject]@{ kind = $Kind; version = $Version }
                source_definition_fingerprint = ('a' * 64)
                source_column = $Column
                native_declaration = 'int'
                representation = 'NATIVE'
            }
        }
    }
}

function New-Receipt([string]$SuiteId, [string]$Source, [string]$Sink, [object[]]$Fields) {
    [pscustomobject]@{
        path = "receipt-$SuiteId.json"
        receipt = [pscustomobject]@{
            api = 'POST /api/compatibility/preview'
            suite_id = $SuiteId
            source_connector_id = $Source
            sink_connector_id = $Sink
            source_catalog_field_count = $Fields.Count
            fields = $Fields
        }
    }
}

function Assert-Status([string]$Name, [string]$Expected, [object]$Result) {
    if ($Result.status -ne $Expected) {
        throw "$Name expected status $Expected, got $($Result.status)"
    }
}

$mysqlSuiteId = 'mysql_8_0.v04_web_preview_to_mysql_8_4'
$mysqlFields = @(0..37 | ForEach-Object {
    New-ReceiptField -Column "column_$_" -Kind 'mysql' -Version '8.4'
})
$mysqlReceipt = New-Receipt -SuiteId $mysqlSuiteId -Source 'mysql_8_0' -Sink 'mysql_8_4' -Fields $mysqlFields
$pass = [pscustomobject]@{ status = 'PASS'; log = 'mysql.log' }
Assert-Status 'valid MySQL receipt' 'PASS' (Get-V04WebPreviewRouteResult $mysqlSuiteId $pass @($mysqlReceipt))
Assert-Status 'missing MySQL receipt' 'FAIL' (Get-V04WebPreviewRouteResult $mysqlSuiteId $pass @())
Assert-Status 'live suite not run' 'REQUIRES_LIVE' (Get-V04WebPreviewRouteResult $mysqlSuiteId $null @())

$wrongApi = New-Receipt -SuiteId $mysqlSuiteId -Source 'mysql_8_0' -Sink 'mysql_8_4' -Fields $mysqlFields
$wrongApi.receipt.api = 'internal recommendation helper'
Assert-Status 'receipt must come from Web field preview API' 'FAIL' (
    Get-V04WebPreviewRouteResult $mysqlSuiteId $pass @($wrongApi)
)

$missingRecommendationFields = @($mysqlFields)
$missingRecommendationFields[0] = New-ReceiptField -Column 'column_0' -Kind 'mysql' -Version '8.4'
$missingRecommendationFields[0].assessment.recommendation.native_declaration = ''
$missingRecommendation = New-Receipt -SuiteId $mysqlSuiteId -Source 'mysql_8_0' -Sink 'mysql_8_4' -Fields $missingRecommendationFields
Assert-Status 'missing recommended target type' 'FAIL' (
    Get-V04WebPreviewRouteResult $mysqlSuiteId $pass @($missingRecommendation)
)

$missingObservedFields = @($mysqlFields)
$missingObservedFields[0] = New-ReceiptField -Column 'column_0' -Kind 'mysql' -Version '8.4'
$missingObservedFields[0].observed_native_type = ''
$missingObservedFields[0].assessment.observed_native_type = ''
$missingObserved = New-Receipt -SuiteId $mysqlSuiteId -Source 'mysql_8_0' -Sink 'mysql_8_4' -Fields $missingObservedFields
Assert-Status 'missing actual target type' 'FAIL' (
    Get-V04WebPreviewRouteResult $mysqlSuiteId $pass @($missingObserved)
)

$wrongVersionFields = @($mysqlFields)
$wrongVersionFields[0] = New-ReceiptField -Column 'column_0' -Kind 'mysql' -Version '8.0'
$wrongVersion = New-Receipt -SuiteId $mysqlSuiteId -Source 'mysql_8_0' -Sink 'mysql_8_4' -Fields $wrongVersionFields
Assert-Status 'wrong target version' 'FAIL' (Get-V04WebPreviewRouteResult $mysqlSuiteId $pass @($wrongVersion))

$missingTypeIdFields = @($mysqlFields)
$missingTypeIdFields[0] = New-ReceiptField -Column 'column_0' -Kind 'mysql' -Version '8.4'
$missingTypeIdFields[0].source_type_ids = @()
$missingTypeId = New-Receipt -SuiteId $mysqlSuiteId -Source 'mysql_8_0' -Sink 'mysql_8_4' -Fields $missingTypeIdFields
Assert-Status 'missing source type ID' 'FAIL' (Get-V04WebPreviewRouteResult $mysqlSuiteId $pass @($missingTypeId))

$mismatchedFingerprintFields = @($mysqlFields)
$mismatchedFingerprintFields[0] = New-ReceiptField -Column 'column_0' -Kind 'mysql' -Version '8.4'
$mismatchedFingerprintFields[0].assessment.recommendation.source_definition_fingerprint = ('b' * 64)
$mismatchedFingerprint = New-Receipt -SuiteId $mysqlSuiteId -Source 'mysql_8_0' -Sink 'mysql_8_4' -Fields $mismatchedFingerprintFields
Assert-Status 'mismatched Source definition fingerprint' 'FAIL' (
    Get-V04WebPreviewRouteResult $mysqlSuiteId $pass @($mismatchedFingerprint)
)

$badRepresentationFields = @($mysqlFields)
$badRepresentationFields[0] = New-ReceiptField -Column 'column_0' -Kind 'mysql' -Version '8.4'
$badRepresentationFields[0].assessment.recommendation.representation = 'UNKNOWN'
$badRepresentation = New-Receipt -SuiteId $mysqlSuiteId -Source 'mysql_8_0' -Sink 'mysql_8_4' -Fields $badRepresentationFields
Assert-Status 'unknown representation' 'FAIL' (Get-V04WebPreviewRouteResult $mysqlSuiteId $pass @($badRepresentation))

$pgSuiteId = 'postgresql_17.v04_web_preview_to_postgresql_15'
$pgReceipts = @(0..3 | ForEach-Object {
    $column = "pg_column_$_"
    New-Receipt -SuiteId $pgSuiteId -Source 'postgresql_17' -Sink 'postgresql_15' -Fields @(
        New-ReceiptField -Column $column -Kind 'postgresql' -Version '15'
    )
})
Assert-Status 'valid PostgreSQL receipts' 'PASS' (
    Get-V04WebPreviewRouteResult $pgSuiteId $pass $pgReceipts
)
Assert-Status 'missing PostgreSQL receipt' 'FAIL' (
    Get-V04WebPreviewRouteResult $pgSuiteId $pass @($pgReceipts | Select-Object -First 3)
)

Write-Output 'v0.4 Web preview receipt checks passed.'
