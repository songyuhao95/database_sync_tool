param(
    [Parameter(Mandatory)][string]$RunId,
    [Parameter(Mandatory)][string]$ShardsRoot,
    [string[]]$OnlySuiteIds = @()
)
$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
$shards = @(Get-ChildItem -LiteralPath $ShardsRoot -Directory |
    Where-Object { $_.Name -ne '_scheduler' } |
    Sort-Object Name |
    ForEach-Object { $_.FullName })
if ($shards.Count -eq 0) { throw 'No shard directories found.' }
$out = Join-Path $root (Join-Path 'target/qualification' $RunId)
if (Test-Path -LiteralPath $out) { throw "Master OutputDirectory already exists: $out" }
if (-not $env:CARGO_PROFILE_TEST_OPT_LEVEL) { $env:CARGO_PROFILE_TEST_OPT_LEVEL = '2' }
if (-not $env:CARGO_PROFILE_TEST_DEBUG) { $env:CARGO_PROFILE_TEST_DEBUG = '0' }
foreach ($name in @('CDC_PREVIEW_PROFILE','CDC_WEB_PREVIEW_BATCH_SIZE')) {
    Remove-Item -LiteralPath "Env:$name" -ErrorAction SilentlyContinue
}
& (Join-Path $root 'scripts/qualify.ps1') -Live `
    -ConfigFile (Join-Path $root 'scripts/test.txt') `
    -OutputDirectory $out `
    -ImportLiveShardDirectory $shards `
    -OnlySuiteIds $OnlySuiteIds
exit $LASTEXITCODE
