# Offline results and live evidence deliberately have separate authorities.
[CmdletBinding()]
param(
    [switch]$Live,
    [string]$ConfigFile = '',
    [string]$BaselineFile = '',
    [string]$OutputDirectory = '',
    [string[]]$AdditionalTypeEvidenceDirectory = @(),
    [switch]$Resume,
    [ValidateRange(0, 2147483647)]
    [int]$SuiteTimeoutMinutes = 0,
    [switch]$LiveShard,
    [string[]]$OnlySuiteIds = @(),
    [string[]]$ImportLiveShardDirectory = @()
)

$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $false
if ($LiveShard -and @($ImportLiveShardDirectory).Count -gt 0) {
    throw 'LiveShard cannot be combined with ImportLiveShardDirectory; run the shards and the importing master as separate invocations.'
}
if (($LiveShard -or @($ImportLiveShardDirectory).Count -gt 0) -and $Resume) {
    throw 'LiveShard and ImportLiveShardDirectory require fresh coordinated output and cannot be combined with -Resume.'
}
$OnlySuiteIds = @($OnlySuiteIds)
$ImportLiveShardDirectory = @($ImportLiveShardDirectory)
. (Join-Path $PSScriptRoot 'path-helpers.ps1')
. (Join-Path $PSScriptRoot 'qualification-route-suites.ps1')
. (Join-Path $PSScriptRoot 'qualification-web-path-gate.ps1')
. (Join-Path $PSScriptRoot 'qualification-v04-web-preview.ps1')
$root = Split-Path -Parent $PSScriptRoot
$OnlySuiteIds = @($OnlySuiteIds | ForEach-Object {
    $text = [string]$_
    if ($text.Contains(',')) {
        $text -split ',' | ForEach-Object { $_.Trim() }
    } else {
        $text.Trim()
    }
})
$normalizedImportShardDirectories = [Collections.Generic.List[string]]::new()
foreach ($entry in @($ImportLiveShardDirectory)) {
    $text = [string]$entry
    $existsAsGiven = $false
    if (-not [string]::IsNullOrWhiteSpace($text)) {
        $candidate = if ([IO.Path]::IsPathRooted($text)) { [IO.Path]::GetFullPath($text) } else { [IO.Path]::GetFullPath((Join-Path $root $text)) }
        $existsAsGiven = Test-Path -LiteralPath $candidate -PathType Container
    }
    if (-not $existsAsGiven -and $text.Contains(',')) {
        foreach ($part in ($text -split ',')) {
            $normalizedImportShardDirectories.Add($part.Trim())
        }
    } else {
        $normalizedImportShardDirectories.Add($text)
    }
}
$ImportLiveShardDirectory = @($normalizedImportShardDirectories)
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

$liveRecoveryDefinitionIds = [Collections.Generic.HashSet[string]]::new([StringComparer]::Ordinal)
foreach ($definition in @($legacy.suites | Where-Object { $_.mode -eq 'Live' -or $_.mode -eq 'Recovery' })) {
    $null = $liveRecoveryDefinitionIds.Add([string]$definition.id)
}
$onlySuiteIdSet = $null
if ($OnlySuiteIds.Count -gt 0) {
    $onlySuiteIdSet = [Collections.Generic.HashSet[string]]::new([StringComparer]::Ordinal)
    $unknownOnlySuiteIds = [Collections.Generic.List[string]]::new()
    foreach ($requestedSuiteId in $OnlySuiteIds) {
        $suiteId = [string]$requestedSuiteId
        if (-not $liveRecoveryDefinitionIds.Contains($suiteId)) {
            if (-not $unknownOnlySuiteIds.Contains($suiteId)) { $unknownOnlySuiteIds.Add($suiteId) }
        } else {
            $null = $onlySuiteIdSet.Add($suiteId)
        }
    }
    if ($unknownOnlySuiteIds.Count -gt 0) {
        throw "OnlySuiteIds contains unknown Live/Recovery suite id(s): $($unknownOnlySuiteIds -join ', ')"
    }
}

if (-not $OutputDirectory) {
    $OutputDirectory = Join-Path $root ('target/qualification/' + [guid]::NewGuid().ToString('N'))
}
$out = [IO.Path]::GetFullPath($OutputDirectory)
if (Test-Path -LiteralPath $out) {
    if (-not (Test-Path -LiteralPath $out -PathType Container)) {
        throw "OutputDirectory exists and is not a directory: $out"
    }
    if (-not $Resume) {
        $existingEntries = @(Get-ChildItem -LiteralPath $out -Force -ErrorAction Stop)
        if ($existingEntries.Count -gt 0) {
            throw "Refusing to reuse non-empty OutputDirectory without -Resume: $out. Use a new or empty OutputDirectory; -Resume is only for intermediate recovery and cannot establish a fresh final qualification run."
        }
    }
} else {
    New-Item -ItemType Directory -Path $out -Force | Out-Null
}

$resolvedImportShardDirectories = @()
if ($ImportLiveShardDirectory.Count -gt 0) {
    $masterOutputRoot = $out.TrimEnd([IO.Path]::DirectorySeparatorChar, [IO.Path]::AltDirectorySeparatorChar)
    $masterOutputPrefix = $masterOutputRoot + [IO.Path]::DirectorySeparatorChar
    $workspaceRootForShards = [IO.Path]::GetFullPath($root).TrimEnd([IO.Path]::DirectorySeparatorChar, [IO.Path]::AltDirectorySeparatorChar)
    $workspacePrefixForShards = $workspaceRootForShards + [IO.Path]::DirectorySeparatorChar
    if ($masterOutputRoot.Equals($workspaceRootForShards, [StringComparison]::OrdinalIgnoreCase) -or
        -not $masterOutputPrefix.StartsWith($workspacePrefixForShards, [StringComparison]::OrdinalIgnoreCase)) {
        throw "Master OutputDirectory must be inside the repository workspace when importing live shards: $out"
    }
    $seenShardDirectories = [Collections.Generic.HashSet[string]]::new([StringComparer]::OrdinalIgnoreCase)
    $resolvedShardDirectoryList = [Collections.Generic.List[string]]::new()
    foreach ($shardDirectory in $ImportLiveShardDirectory) {
        if ([string]::IsNullOrWhiteSpace([string]$shardDirectory)) {
            throw 'ImportLiveShardDirectory contains an empty directory path.'
        }
        $resolvedShard = if ([IO.Path]::IsPathRooted([string]$shardDirectory)) {
            [IO.Path]::GetFullPath([string]$shardDirectory)
        } else {
            [IO.Path]::GetFullPath((Join-Path $root ([string]$shardDirectory)))
        }
        if (-not (Test-Path -LiteralPath $resolvedShard -PathType Container)) {
            throw "Live shard directory does not exist: $shardDirectory"
        }
        $resolvedShardRoot = $resolvedShard.TrimEnd([IO.Path]::DirectorySeparatorChar, [IO.Path]::AltDirectorySeparatorChar)
        if (-not $seenShardDirectories.Add($resolvedShardRoot)) {
            throw "Duplicate Live shard directory: $shardDirectory"
        }
        $shardPrefix = $resolvedShardRoot + [IO.Path]::DirectorySeparatorChar
        if ($resolvedShardRoot.Equals($masterOutputRoot, [StringComparison]::OrdinalIgnoreCase) -or
            $shardPrefix.StartsWith($masterOutputPrefix, [StringComparison]::OrdinalIgnoreCase) -or
            $masterOutputPrefix.StartsWith($shardPrefix, [StringComparison]::OrdinalIgnoreCase)) {
            throw "Master OutputDirectory and Live shard directories must be separate: $shardDirectory"
        }
        if (-not $shardPrefix.StartsWith($workspacePrefixForShards, [StringComparison]::OrdinalIgnoreCase)) {
            throw "Live shard directory must be inside the repository workspace so evidence paths can be rewritten: $shardDirectory"
        }
        if (-not (Test-Path -LiteralPath (Join-Path (Join-Path $resolvedShardRoot 'runner-state') 'suite-results') -PathType Container)) {
            throw "Live shard directory is missing runner-state/suite-results: $shardDirectory"
        }
        $resolvedShardDirectoryList.Add($resolvedShardRoot)
    }
    $resolvedImportShardDirectories = @($resolvedShardDirectoryList)
}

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

$runId = (Get-Date -Format 'yyyyMMdd-HHmmss') + '-' + [guid]::NewGuid().ToString('N').Substring(0, 8)
$runStartedAtUtc = [DateTime]::UtcNow
$runnerStateDirectory = Join-Path $out 'runner-state'
if ($Resume -and (Test-Path -LiteralPath $runnerStateDirectory)) {
    $archivedRunnerState = Join-Path $out ('runner-state.prev-' + (Get-Date -Format 'yyyyMMdd-HHmmss') + '-' + [guid]::NewGuid().ToString('N').Substring(0, 6))
    Move-Item -LiteralPath $runnerStateDirectory -Destination $archivedRunnerState
}
$suiteResultsDirectory = Join-Path $runnerStateDirectory 'suite-results'
New-Item -ItemType Directory -Path $suiteResultsDirectory -Force | Out-Null
$heartbeatPath = Join-Path $runnerStateDirectory 'heartbeat.json'
$script:runId = $runId
$script:runnerScriptName = 'qualify.ps1'
$script:runnerState = 'running'
$script:runnerStartedAtUtc = $runStartedAtUtc
$script:runnerCurrentSuite = $null
$script:runnerCurrentSuiteStartedAtUtc = $null
$script:runnerLastOutputAtUtc = $null
$script:runnerLastHeartbeatWriteUtc = [DateTime]::MinValue
$script:runnerHeartbeatPath = $heartbeatPath
$script:runnerSuiteResultsDirectory = $suiteResultsDirectory
$script:runnerPlannedSuiteCount = 0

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

function Get-RunnerTimestamp([DateTime]$Value) {
    return $Value.ToUniversalTime().ToString('o', [Globalization.CultureInfo]::InvariantCulture)
}

function Protect-RunnerText([string]$Text) {
    $value = $Text
    foreach ($secret in $secrets) {
        if (-not [string]::IsNullOrEmpty($secret)) {
            $value = $value.Replace($secret, '[REDACTED]')
        }
    }
    return $value
}

function Write-RunnerJsonAtomic {
    param([Parameter(Mandatory)][string]$Path, [Parameter(Mandatory)]$Value)
    $directory = Split-Path -Parent $Path
    if (-not (Test-Path -LiteralPath $directory -PathType Container)) {
        New-Item -ItemType Directory -Path $directory -Force | Out-Null
    }
    $json = $Value | ConvertTo-Json -Depth 20
    $temporary = Join-Path $directory ('.' + [IO.Path]::GetFileName($Path) + '.' + [guid]::NewGuid().ToString('N') + '.tmp')
    [IO.File]::WriteAllText($temporary, $json, [Text.UTF8Encoding]::new($false))
    try {
        if (Test-Path -LiteralPath $Path) {
            [IO.File]::Replace($temporary, $Path, $null)
        } else {
            [IO.File]::Move($temporary, $Path)
        }
    } catch {
        Move-Item -LiteralPath $temporary -Destination $Path -Force
    }
}

function Write-RunnerHeartbeat {
    param([switch]$Force)
    if ([string]::IsNullOrWhiteSpace($script:runnerHeartbeatPath)) { return }
    $now = [DateTime]::UtcNow
    if (-not $Force -and ($now - $script:runnerLastHeartbeatWriteUtc).TotalMilliseconds -lt 900) { return }
    $script:runnerLastHeartbeatWriteUtc = $now
    $elapsedSeconds = 0.0
    if ($null -ne $script:runnerStartedAtUtc) {
        $elapsedSeconds = ($now - $script:runnerStartedAtUtc).TotalSeconds
    }
    $suiteStartedAt = $null
    $suiteElapsedSeconds = 0.0
    $lastOutputAt = $null
    if ($null -ne $script:runnerCurrentSuiteStartedAtUtc) {
        $suiteStartedAt = Get-RunnerTimestamp $script:runnerCurrentSuiteStartedAtUtc
        $suiteElapsedSeconds = ($now - $script:runnerCurrentSuiteStartedAtUtc).TotalSeconds
    }
    if ($null -ne $script:runnerLastOutputAtUtc) {
        $lastOutputAt = Get-RunnerTimestamp $script:runnerLastOutputAtUtc
    }
    $heartbeat = [ordered]@{
        schema = 'cdc.runner-heartbeat.v1'
        runner = $script:runnerScriptName
        run_id = $script:runId
        pid = $PID
        state = $script:runnerState
        started_at = Get-RunnerTimestamp $script:runnerStartedAtUtc
        updated_at = Get-RunnerTimestamp $now
        elapsed_seconds = [math]::Round($elapsedSeconds, 2)
        current_suite = $script:runnerCurrentSuite
        suite_started_at = $suiteStartedAt
        suite_elapsed_seconds = [math]::Round($suiteElapsedSeconds, 2)
        last_output_at = $lastOutputAt
        suites_completed = @($results).Count
        suite_total = $script:runnerPlannedSuiteCount
        suite_results_directory = 'runner-state/suite-results'
    }
    try {
        Write-RunnerJsonAtomic -Path $script:runnerHeartbeatPath -Value $heartbeat
    } catch {
        Write-Warning "Could not write runner heartbeat: $($_.Exception.Message)"
    }
}

function Write-RunnerSuiteResult {
    param(
        [Parameter(Mandatory)]$Record,
        [Parameter(Mandatory)][DateTime]$StartedAt,
        [Parameter(Mandatory)][DateTime]$FinishedAt,
        [Parameter(Mandatory)][double]$ElapsedSeconds,
        [bool]$TimedOut = $false,
        [bool]$Resumed = $false,
        [string]$Detail = ''
    )
    $suiteId = if ($null -ne $Record.PSObject.Properties['id']) {
        [string]$Record.id
    } elseif ($null -ne $Record.PSObject.Properties['suite']) {
        [string]$Record.suite
    } else {
        'suite'
    }
    $safeName = $suiteId
    foreach ($invalidCharacter in [IO.Path]::GetInvalidFileNameChars()) {
        $safeName = $safeName.Replace([string]$invalidCharacter, '_')
    }
    $stateRecord = [ordered]@{
        schema = 'cdc.runner-suite-result.v1'
        runner = $script:runnerScriptName
        runner_pid = $PID
        run_id = $script:runId
        suite = $suiteId
        status = [string]$Record.status
        timed_out = [bool]$TimedOut
        resumed = [bool]$Resumed
        started_at = Get-RunnerTimestamp $StartedAt
        finished_at = Get-RunnerTimestamp $FinishedAt
        duration_seconds = [math]::Round($ElapsedSeconds, 2)
        detail = $Detail
        log = [string]$Record.log
        result = $Record
    }
    $path = Join-Path $script:runnerSuiteResultsDirectory ($safeName + '.json')
    try {
        Write-RunnerJsonAtomic -Path $path -Value $stateRecord
    } catch {
        Write-Warning "Could not write suite result for ${suiteId}: $($_.Exception.Message)"
    }
}

function ConvertTo-RunnerProcessArgument([string]$Value) {
    if ($Value.Length -eq 0) { return '""' }
    if ($Value -notmatch '[\s"]') { return $Value }
    $escaped = [regex]::Replace($Value, '(\\*)"', '$1$1\"')
    $escaped = [regex]::Replace($escaped, '(\\+)$', '$1$1')
    return '"' + $escaped + '"'
}

function Initialize-RunnerJobSupport {
    if ($env:OS -ne 'Windows_NT') { return $false }
    if ('CdcRunnerProcessTree' -as [type]) { return $true }
    try {
        Add-Type -ErrorAction Stop -TypeDefinition @'
using System;
using System.Runtime.InteropServices;

public static class CdcRunnerProcessTree
{
    [StructLayout(LayoutKind.Sequential)]
    private struct JOBOBJECT_BASIC_LIMIT_INFORMATION
    {
        public long PerProcessUserTimeLimit;
        public long PerJobUserTimeLimit;
        public uint LimitFlags;
        public UIntPtr MinimumWorkingSetSize;
        public UIntPtr MaximumWorkingSetSize;
        public uint ActiveProcessLimit;
        public UIntPtr Affinity;
        public uint PriorityClass;
        public uint SchedulingClass;
    }

    [StructLayout(LayoutKind.Sequential)]
    private struct IO_COUNTERS
    {
        public ulong ReadOperationCount;
        public ulong WriteOperationCount;
        public ulong OtherOperationCount;
        public ulong ReadTransferCount;
        public ulong WriteTransferCount;
        public ulong OtherTransferCount;
    }

    [StructLayout(LayoutKind.Sequential)]
    private struct JOBOBJECT_EXTENDED_LIMIT_INFORMATION
    {
        public JOBOBJECT_BASIC_LIMIT_INFORMATION BasicLimitInformation;
        public IO_COUNTERS IoInfo;
        public UIntPtr ProcessMemoryLimit;
        public UIntPtr JobMemoryLimit;
        public UIntPtr PeakProcessMemoryUsed;
        public UIntPtr PeakJobMemoryUsed;
    }

    [StructLayout(LayoutKind.Sequential)]
    private struct JOBOBJECT_BASIC_ACCOUNTING_INFORMATION
    {
        public long TotalUserTime;
        public long TotalKernelTime;
        public long ThisPeriodTotalUserTime;
        public long ThisPeriodTotalKernelTime;
        public uint TotalPageFaultCount;
        public uint TotalProcesses;
        public uint ActiveProcesses;
        public uint TotalTerminatedProcesses;
    }

    [DllImport("kernel32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
    private static extern IntPtr CreateJobObject(IntPtr lpJobAttributes, string lpName);

    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool SetInformationJobObject(
        IntPtr hJob,
        int JobObjectInfoClass,
        IntPtr lpJobObjectInfo,
        uint cbJobObjectInfoLength);

    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool AssignProcessToJobObject(IntPtr hJob, IntPtr hProcess);

    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool TerminateJobObject(IntPtr hJob, uint uExitCode);

    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool QueryInformationJobObject(
        IntPtr hJob,
        int JobObjectInfoClass,
        IntPtr lpJobObjectInfo,
        uint cbJobObjectInfoLength,
        out uint lpReturnLength);

    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool CloseHandle(IntPtr hObject);

    public static IntPtr CreateKillOnCloseJob()
    {
        const uint JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE = 0x2000;
        const int JobObjectExtendedLimitInformation = 9;
        IntPtr job = CreateJobObject(IntPtr.Zero, null);
        if (job == IntPtr.Zero) { return IntPtr.Zero; }
        JOBOBJECT_EXTENDED_LIMIT_INFORMATION info = new JOBOBJECT_EXTENDED_LIMIT_INFORMATION();
        info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        int size = Marshal.SizeOf(typeof(JOBOBJECT_EXTENDED_LIMIT_INFORMATION));
        IntPtr buffer = Marshal.AllocHGlobal(size);
        try
        {
            Marshal.StructureToPtr(info, buffer, false);
            if (!SetInformationJobObject(job, JobObjectExtendedLimitInformation, buffer, (uint)size))
            {
                CloseHandle(job);
                return IntPtr.Zero;
            }
        }
        finally
        {
            Marshal.FreeHGlobal(buffer);
        }
        return job;
    }

    public static bool AssignProcess(IntPtr job, IntPtr processHandle)
    {
        if (job == IntPtr.Zero || processHandle == IntPtr.Zero) { return false; }
        return AssignProcessToJobObject(job, processHandle);
    }

    public static bool Terminate(IntPtr job, uint exitCode)
    {
        if (job == IntPtr.Zero) { return false; }
        return TerminateJobObject(job, exitCode);
    }

    public static int ActiveProcessCount(IntPtr job)
    {
        const int JobObjectBasicAccountingInformation = 1;
        if (job == IntPtr.Zero) { return -1; }
        JOBOBJECT_BASIC_ACCOUNTING_INFORMATION info = new JOBOBJECT_BASIC_ACCOUNTING_INFORMATION();
        int size = Marshal.SizeOf(typeof(JOBOBJECT_BASIC_ACCOUNTING_INFORMATION));
        IntPtr buffer = Marshal.AllocHGlobal(size);
        try
        {
            Marshal.StructureToPtr(info, buffer, false);
            uint returned = 0;
            if (!QueryInformationJobObject(
                job,
                JobObjectBasicAccountingInformation,
                buffer,
                (uint)size,
                out returned))
            {
                return -1;
            }
            info = (JOBOBJECT_BASIC_ACCOUNTING_INFORMATION)Marshal.PtrToStructure(
                buffer,
                typeof(JOBOBJECT_BASIC_ACCOUNTING_INFORMATION));
            return (int)info.ActiveProcesses;
        }
        finally
        {
            Marshal.FreeHGlobal(buffer);
        }
    }

    public static void Close(IntPtr job)
    {
        if (job != IntPtr.Zero) { CloseHandle(job); }
    }
}
'@
        return [bool]('CdcRunnerProcessTree' -as [type])
    } catch {
        Write-Warning "Could not initialize Windows process-tree tracking: $($_.Exception.Message)"
        return $false
    }
}

function New-RunnerProcessJob {
    if (-not (Initialize-RunnerJobSupport)) { return [IntPtr]::Zero }
    try {
        $job = [CdcRunnerProcessTree]::CreateKillOnCloseJob()
        if ($job -eq [IntPtr]::Zero) {
            Write-Warning 'Could not create a Windows Job Object for process-tree tracking.'
            return [IntPtr]::Zero
        }
        return $job
    } catch {
        Write-Warning "Could not create a Windows Job Object for process-tree tracking: $($_.Exception.Message)"
        return [IntPtr]::Zero
    }
}

function Close-RunnerProcessJob {
    param([IntPtr]$JobHandle = [IntPtr]::Zero)
    if ($JobHandle -ne [IntPtr]::Zero) {
        try { [CdcRunnerProcessTree]::Close($JobHandle) } catch { }
    }
}

function Stop-RunnerProcessTree {
    param(
        [Parameter(Mandatory)][System.Diagnostics.Process]$Process,
        [IntPtr]$JobHandle = [IntPtr]::Zero
    )
    if ($JobHandle -ne [IntPtr]::Zero) {
        $activeProcesses = -1
        try { $activeProcesses = [CdcRunnerProcessTree]::ActiveProcessCount($JobHandle) } catch { $activeProcesses = -1 }
        if ($activeProcesses -eq 0) {
            try { [void]$Process.WaitForExit(1000) } catch { }
            return $true
        }
        if ($activeProcesses -gt 0) {
            try { [void][CdcRunnerProcessTree]::Terminate($JobHandle, 1) } catch { }
            try { [void]$Process.WaitForExit(10000) } catch { }
            for ($attempt = 0; $attempt -lt 100; $attempt++) {
                try { $activeProcesses = [CdcRunnerProcessTree]::ActiveProcessCount($JobHandle) } catch { $activeProcesses = -1 }
                if ($activeProcesses -eq 0) { return $true }
                if ($activeProcesses -lt 0) { break }
                Start-Sleep -Milliseconds 100
            }
        }
        # The Job Object is authoritative; if it cannot be queried/terminated,
        # still kill the root but do not claim the whole tree was confirmed.
        try { if (-not $Process.HasExited) { $Process.Kill() } } catch { }
        try { [void]$Process.WaitForExit(10000) } catch { }
        return $false
    }
    $hasExited = $false
    try { $hasExited = $Process.HasExited } catch { $hasExited = $true }
    if (-not $hasExited -and $env:OS -eq 'Windows_NT') {
        $taskkill = if ($env:SystemRoot) { Join-Path $env:SystemRoot 'System32\taskkill.exe' } else { 'taskkill.exe' }
        if (-not (Test-Path -LiteralPath $taskkill)) { $taskkill = 'taskkill.exe' }
        $savedPreference = $ErrorActionPreference
        $ErrorActionPreference = 'Continue'
        try {
            & $taskkill '/PID' ([string]$Process.Id) '/T' '/F' *> $null
        } catch {
        } finally {
            $ErrorActionPreference = $savedPreference
        }
    }
    try { $Process.Refresh() } catch { }
    if (-not $Process.HasExited) {
        try { $Process.Kill() } catch { }
    }
    try { [void]$Process.WaitForExit(10000) } catch { }
    return $false
}

function Invoke-RunnerCargoProcess {
    param(
        [Parameter(Mandatory)][string]$FilePath,
        [string[]]$Arguments = @(),
        [Parameter(Mandatory)][string]$WorkingDirectory,
        [double]$TimeoutSeconds = 0.0,
        [Parameter(Mandatory)][DateTime]$StartedAtUtc,
        [Parameter(Mandatory)][System.IO.StreamWriter]$LogWriter,
        [Parameter(Mandatory)][AllowEmptyCollection()][System.Collections.Generic.List[string]]$Lines,
        [Parameter(Mandatory)][hashtable]$State
    )
    $process = $null
    $jobHandle = [IntPtr]::Zero
    $stdoutTask = $null
    $stderrTask = $null
    $drainDeadlineUtc = $null
    $timedOut = $false
    $processTreeTerminated = $true
    $maxLinesPerStreamPerPass = 32
    try {
        $psi = New-Object System.Diagnostics.ProcessStartInfo
        $psi.FileName = $FilePath
        $psi.Arguments = (@($Arguments) | ForEach-Object { ConvertTo-RunnerProcessArgument ([string]$_) }) -join ' '
        $psi.WorkingDirectory = $WorkingDirectory
        $psi.UseShellExecute = $false
        $psi.RedirectStandardOutput = $true
        $psi.RedirectStandardError = $true
        $psi.CreateNoWindow = $true
        $psi.StandardOutputEncoding = [Text.UTF8Encoding]::new($false)
        $psi.StandardErrorEncoding = [Text.UTF8Encoding]::new($false)
        $process = New-Object System.Diagnostics.Process
        $process.StartInfo = $psi
        $jobHandle = New-RunnerProcessJob
        [void]$process.Start()
        if ($jobHandle -ne [IntPtr]::Zero) {
            $assigned = $false
            try { $assigned = [CdcRunnerProcessTree]::AssignProcess($jobHandle, $process.Handle) } catch { $assigned = $false }
            if (-not $assigned) {
                Close-RunnerProcessJob -JobHandle $jobHandle
                $jobHandle = [IntPtr]::Zero
            }
        }
        $stdoutTask = $process.StandardOutput.ReadLineAsync()
        $stderrTask = $process.StandardError.ReadLineAsync()

        while ($true) {
            $wroteLine = $false
            $stdoutLines = 0
            while ($null -ne $stdoutTask -and $stdoutTask.IsCompleted -and $stdoutLines -lt $maxLinesPerStreamPerPass) {
                $rawLine = $null
                try { $rawLine = $stdoutTask.Result } catch { $rawLine = $null }
                if ($null -eq $rawLine) { $stdoutTask = $null; break }
                $line = Protect-RunnerText ([string]$rawLine)
                $Lines.Add($line)
                $LogWriter.WriteLine($line)
                $LogWriter.Flush()
                Write-Output $line
                $wroteLine = $true
                $stdoutLines++
                $stdoutTask = $process.StandardOutput.ReadLineAsync()
            }
            $stderrLines = 0
            while ($null -ne $stderrTask -and $stderrTask.IsCompleted -and $stderrLines -lt $maxLinesPerStreamPerPass) {
                $rawLine = $null
                try { $rawLine = $stderrTask.Result } catch { $rawLine = $null }
                if ($null -eq $rawLine) { $stderrTask = $null; break }
                $line = Protect-RunnerText ([string]$rawLine)
                $Lines.Add($line)
                $LogWriter.WriteLine($line)
                $LogWriter.Flush()
                Write-Output $line
                $wroteLine = $true
                $stderrLines++
                $stderrTask = $process.StandardError.ReadLineAsync()
            }
            if ($wroteLine) {
                $script:runnerLastOutputAtUtc = [DateTime]::UtcNow
                Write-RunnerHeartbeat
            }

            $now = [DateTime]::UtcNow
            $hasExited = $false
            try { $hasExited = $process.HasExited } catch { $hasExited = $true }
            if (-not $timedOut -and $TimeoutSeconds -gt 0 -and -not $hasExited -and
                (($now - $StartedAtUtc).TotalSeconds -ge $TimeoutSeconds)) {
                $timedOut = $true
                $processTreeTerminated = Stop-RunnerProcessTree -Process $process -JobHandle $jobHandle
                $drainDeadlineUtc = [DateTime]::UtcNow.AddSeconds(5)
            }
            if ($hasExited -and $null -eq $stdoutTask -and $null -eq $stderrTask) { break }
            if ($null -ne $drainDeadlineUtc -and $now -ge $drainDeadlineUtc) { break }
            if ($hasExited -and $null -eq $drainDeadlineUtc) {
                $drainDeadlineUtc = [DateTime]::UtcNow.AddSeconds(5)
            }
            Write-RunnerHeartbeat
            if (-not $wroteLine) { Start-Sleep -Milliseconds 100 }
        }
        Write-RunnerHeartbeat -Force
    } finally {
        if ($null -ne $process) {
            $cleanupConfirmed = $false
            try { $cleanupConfirmed = Stop-RunnerProcessTree -Process $process -JobHandle $jobHandle } catch { $cleanupConfirmed = $false }
            $processTreeTerminated = $cleanupConfirmed
            try { [void]$process.WaitForExit(5000) } catch { }
            try {
                $State['ExitCode'] = $process.ExitCode
            } catch {
                if ($null -eq $State['ExitCode']) { $State['ExitCode'] = -1 }
            }
            try { $process.Dispose() } catch { }
        }
        Close-RunnerProcessJob -JobHandle $jobHandle
        $State['TimedOut'] = $timedOut
        $State['TreeTerminated'] = $processTreeTerminated
    }
}

function Run-Suite([object]$Suite, [string[]]$Required, [bool]$Execute) {
    $suiteStartedAtUtc = [DateTime]::UtcNow
    $suiteTimer = [Diagnostics.Stopwatch]::StartNew()
    $script:runnerCurrentSuite = [string]$Suite.id
    $script:runnerCurrentSuiteStartedAtUtc = $suiteStartedAtUtc
    $script:runnerLastOutputAtUtc = $null
    Write-RunnerHeartbeat -Force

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
    $detail = ''
    $blockingPrerequisite = $null
    $timedOut = $false
    $resumed = $false
    $logName = "$($Suite.id).log"
    $logPath = Join-Path $out $logName
    $logWriter = $null

    try {
        if ($Resume -and $Execute -and $missing.Count -eq 0 -and
            [string]$Suite.mode -eq 'Live') {
            if (Test-Path -LiteralPath $logPath -PathType Leaf) {
                $prior = @(Get-Content -LiteralPath $logPath)
                if (@($prior | Where-Object { $_ -match 'test result: FAILED' }).Count -eq 0 -and
                    @($prior | Where-Object { $_ -match 'test result: ok\. [1-9][0-9]* passed;' }).Count -gt 0) {
                    $exitCode = 0
                    $status = 'PASS'
                    $resumed = $true
                }
            }
        }

        if (-not $resumed) {
            $logWriter = New-Object System.IO.StreamWriter($logPath, $false, [Text.UTF8Encoding]::new($false))
            $logWriter.AutoFlush = $true
        }

        if (-not $Execute) {
            $missing = @('LIVE_MODE_NOT_REQUESTED')
            $detail = 'Live mode not requested.'
            if ($null -ne $logWriter) {
                $logWriter.WriteLine($detail)
                $logWriter.Flush()
            }
        } elseif ($missing.Count -gt 0) {
            $detail = "Missing environment: $($missing -join ', ')"
            if ($null -ne $logWriter) {
                $logWriter.WriteLine($detail)
                $logWriter.Flush()
            }
        } elseif (-not $resumed) {
            $timeoutSeconds = if ($SuiteTimeoutMinutes -gt 0) { [double]$SuiteTimeoutMinutes * 60.0 } else { 0.0 }
            $runState = @{
                ExitCode = $null
                TimedOut = $false
                TreeTerminated = $true
            }
            $cargoCommand = Get-Command cargo -CommandType Application -ErrorAction Stop | Select-Object -First 1
            $cargoPath = $cargoCommand.Path
            if ([string]::IsNullOrWhiteSpace($cargoPath)) { $cargoPath = $cargoCommand.Source }
            Invoke-RunnerCargoProcess -FilePath ([string]$cargoPath) -Arguments @($Suite.args) `
                -WorkingDirectory $root -TimeoutSeconds $timeoutSeconds -StartedAtUtc $suiteStartedAtUtc `
                -LogWriter $logWriter -Lines $lines -State $runState
            $exitCode = $runState['ExitCode']
            $timedOut = [bool]$runState['TimedOut']
            $processTreeTerminated = [bool]$runState['TreeTerminated']

            if ($timedOut) {
                $status = 'TIMEOUT'
                $detail = "Suite exceeded SuiteTimeoutMinutes=$SuiteTimeoutMinutes minutes; process tree terminated."
                if (-not $processTreeTerminated) {
                    $detail = "Suite exceeded SuiteTimeoutMinutes=$SuiteTimeoutMinutes minutes; process tree termination could not be confirmed."
                }
                $lines.Add($detail)
                $logWriter.WriteLine($detail)
                $logWriter.Flush()
                Write-Output $detail
            } else {
                if ($exitCode -ne 0) { throw "Cargo exited with code $exitCode" }
                if (-not ($lines -match 'test result: ok\. [1-9][0-9]* passed;')) {
                    throw 'No passing test was executed; check the test filter in test-matrix.json.'
                }
                $status = 'PASS'
            }
        }
    } catch {
        $status = 'FAIL'
        $detail = Protect-RunnerText ([string]$_.Exception.Message)
        if ($Suite.id -match '^postgresql_(15|16|17)\.postgis_(spatial|native_sink)$' -and
            @($lines | Where-Object { $_ -match 'pg_available_extensions has no postgis entry' }).Count -gt 0) {
            $blockingPrerequisite = 'POSTGIS_SERVER_PACKAGE_MISSING'
        }
        $lines.Add($detail)
        if ($null -ne $logWriter) {
            try {
                $logWriter.WriteLine($detail)
                $logWriter.Flush()
            } catch { }
        }
    } finally {
        $suiteTimer.Stop()
        if ($null -ne $logWriter) {
            try { $logWriter.Dispose() } catch { }
            $logWriter = $null
        }
        $evidenceArtifacts = @()
        if ($typeEvidenceDirectory -and (Test-Path -LiteralPath $typeEvidenceDirectory -PathType Container)) {
            $evidenceArtifacts = @(Get-ChildItem -LiteralPath $typeEvidenceDirectory -File -Filter '*.json' |
                Where-Object { -not $existingEvidence.Contains($_.FullName) } |
                ForEach-Object { (Get-RepoRelativePath $root $_.FullName).Replace('\', '/') })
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
        Write-RunnerSuiteResult -Record $record -StartedAt $suiteStartedAtUtc -FinishedAt ([DateTime]::UtcNow) `
            -ElapsedSeconds $suiteTimer.Elapsed.TotalSeconds -TimedOut $timedOut -Resumed $resumed -Detail $detail
        $script:runnerCurrentSuite = $null
        $script:runnerCurrentSuiteStartedAtUtc = $null
        Write-RunnerHeartbeat -Force
    }
}

function Get-SuiteResult([string]$Id) {
    return $results | Where-Object { $_.id -eq $Id } | Select-Object -First 1
}

function Import-LiveShardDirectories {
    param(
        [Parameter(Mandatory)][string[]]$ShardDirectories,
        [Parameter(Mandatory)][AllowEmptyCollection()][string[]]$ExpectedSuiteIds,
        [Parameter(Mandatory)][string]$MasterOutputDirectory,
        [Parameter(Mandatory)][string]$TypeEvidenceDirectory,
        [Parameter(Mandatory)][string]$WorkspaceRoot,
        [Parameter(Mandatory)][AllowEmptyCollection()][System.Collections.Generic.List[object]]$Results
    )
    $workspaceFull = [IO.Path]::GetFullPath($WorkspaceRoot).TrimEnd([IO.Path]::DirectorySeparatorChar, [IO.Path]::AltDirectorySeparatorChar)
    $workspacePrefix = $workspaceFull + [IO.Path]::DirectorySeparatorChar
    $masterFull = [IO.Path]::GetFullPath($MasterOutputDirectory).TrimEnd([IO.Path]::DirectorySeparatorChar, [IO.Path]::AltDirectorySeparatorChar)
    $masterPrefix = $masterFull + [IO.Path]::DirectorySeparatorChar
    $typeEvidenceFull = [IO.Path]::GetFullPath($TypeEvidenceDirectory)
    if ($masterFull.Equals($workspaceFull, [StringComparison]::OrdinalIgnoreCase) -or
        -not $masterPrefix.StartsWith($workspacePrefix, [StringComparison]::OrdinalIgnoreCase)) {
        throw "Master OutputDirectory must be inside the repository workspace when importing live shards: $MasterOutputDirectory"
    }
    if (-not (Test-Path -LiteralPath $typeEvidenceFull -PathType Container)) {
        New-Item -ItemType Directory -Path $typeEvidenceFull -Force | Out-Null
    }

    $expectedSet = [Collections.Generic.HashSet[string]]::new([StringComparer]::Ordinal)
    foreach ($expectedId in @($ExpectedSuiteIds)) {
        $id = [string]$expectedId
        if ([string]::IsNullOrWhiteSpace($id)) {
            throw 'Expected Live/Recovery suite id cannot be empty.'
        }
        if (-not $expectedSet.Add($id)) {
            throw "Expected Live/Recovery suite id is duplicated: $id"
        }
    }

    $resolvedShards = [Collections.Generic.List[string]]::new()
    $seenShardPaths = [Collections.Generic.HashSet[string]]::new([StringComparer]::OrdinalIgnoreCase)
    foreach ($shardDirectory in @($ShardDirectories)) {
        if ([string]::IsNullOrWhiteSpace([string]$shardDirectory)) {
            throw 'Live shard directory path cannot be empty.'
        }
        $shardFull = if ([IO.Path]::IsPathRooted([string]$shardDirectory)) {
            [IO.Path]::GetFullPath([string]$shardDirectory)
        } else {
            [IO.Path]::GetFullPath((Join-Path $workspaceFull ([string]$shardDirectory)))
        }
        $shardFull = $shardFull.TrimEnd([IO.Path]::DirectorySeparatorChar, [IO.Path]::AltDirectorySeparatorChar)
        if (-not (Test-Path -LiteralPath $shardFull -PathType Container)) {
            throw "Live shard directory does not exist: $shardDirectory"
        }
        if (-not $seenShardPaths.Add($shardFull)) {
            throw "Duplicate Live shard directory: $shardDirectory"
        }
        $shardPrefix = $shardFull + [IO.Path]::DirectorySeparatorChar
        if ($shardFull.Equals($masterFull, [StringComparison]::OrdinalIgnoreCase) -or
            $shardPrefix.StartsWith($masterPrefix, [StringComparison]::OrdinalIgnoreCase) -or
            $masterPrefix.StartsWith($shardPrefix, [StringComparison]::OrdinalIgnoreCase)) {
            throw "Master OutputDirectory and Live shard directories must be separate: $shardDirectory"
        }
        if (-not $shardPrefix.StartsWith($workspacePrefix, [StringComparison]::OrdinalIgnoreCase)) {
            throw "Live shard directory must be inside the repository workspace so evidence paths can be rewritten: $shardDirectory"
        }
        if (-not (Test-Path -LiteralPath (Join-Path (Join-Path $shardFull 'runner-state') 'suite-results') -PathType Container)) {
            throw "Live shard directory is missing runner-state/suite-results: $shardDirectory"
        }
        $resolvedShards.Add($shardFull)
    }

    $recordsBySuite = @{}
    $shardPlans = [Collections.Generic.List[object]]::new()
    foreach ($shardFull in $resolvedShards) {
        $suiteResultsDir = Join-Path (Join-Path $shardFull 'runner-state') 'suite-results'
        $recordFiles = @(Get-ChildItem -LiteralPath $suiteResultsDir -File -Filter '*.json' | Sort-Object Name)
        $shardRecords = [Collections.Generic.List[object]]::new()
        foreach ($recordFile in $recordFiles) {
            try {
                $state = Get-Content -LiteralPath $recordFile.FullName -Raw | ConvertFrom-Json
            } catch {
                throw "Live shard suite result is not valid JSON: $($recordFile.FullName): $($_.Exception.Message)"
            }
            if ($null -eq $state -or $state -isnot [pscustomobject] -or [string]$state.schema -cne 'cdc.runner-suite-result.v1') {
                throw "Live shard suite result has unexpected schema (expected cdc.runner-suite-result.v1): $($recordFile.FullName)"
            }
            $suiteId = [string]$state.suite
            if ([string]::IsNullOrWhiteSpace($suiteId)) {
                throw "Live shard suite result has no suite id: $($recordFile.FullName)"
            }
            if (-not $expectedSet.Contains($suiteId)) {
                throw "Live shard '$shardFull' contains unknown suite id '$suiteId' that is not an expected executed Live/Recovery definition."
            }
            if ($recordsBySuite.ContainsKey($suiteId)) {
                throw "Live shard suite '$suiteId' appears more than once across shards ('$($recordsBySuite[$suiteId].ShardRoot)' and '$shardFull')."
            }
            $result = $state.result
            if ($null -eq $result -or $result -isnot [pscustomobject]) {
                throw "Live shard suite result for '$suiteId' has no result object: $($recordFile.FullName)"
            }
            if ([string]$result.id -cne $suiteId) {
                throw "Live shard suite result for '$suiteId' has mismatched result.id '$([string]$result.id)': $($recordFile.FullName)"
            }
            $logRelative = [string]$state.log
            if ([string]::IsNullOrWhiteSpace($logRelative)) {
                throw "Live shard suite result for '$suiteId' has no log path: $($recordFile.FullName)"
            }
            $logSource = [IO.Path]::GetFullPath([IO.Path]::Combine($shardFull, $logRelative.Replace('/', '\')))
            $shardPrefix = $shardFull + [IO.Path]::DirectorySeparatorChar
            if (-not $logSource.StartsWith($shardPrefix, [StringComparison]::OrdinalIgnoreCase) -or
                -not (Test-Path -LiteralPath $logSource -PathType Leaf)) {
                throw "Live shard log for '$suiteId' does not exist inside shard '$shardFull': $logRelative"
            }
            $logName = [IO.Path]::GetFileName($logSource)
            if ([string]::IsNullOrWhiteSpace($logName)) {
                throw "Live shard log for '$suiteId' has no file name inside shard '$shardFull': $logRelative"
            }
            $resultLog = if ($null -ne $result.PSObject.Properties['log']) { [string]$result.log } else { '' }
            if (-not [string]::IsNullOrWhiteSpace($resultLog) -and
                [IO.Path]::GetFileName($resultLog.Replace('/', '\')) -cne $logName) {
                throw "Live shard suite result for '$suiteId' has log '$resultLog' that does not match runner-state log '$logRelative'."
            }
            $plan = [pscustomobject]@{
                ShardRoot = $shardFull
                SuiteId = $suiteId
                RecordFile = $recordFile.FullName
                State = $state
                Result = $result
                LogSource = $logSource
                LogName = $logName
            }
            $recordsBySuite[$suiteId] = $plan
            $shardRecords.Add($plan)
        }
        $shardPlans.Add([pscustomobject]@{ ShardRoot = $shardFull; Records = @($shardRecords) })
    }
    $missingSuites = @($ExpectedSuiteIds | Where-Object { -not $recordsBySuite.ContainsKey([string]$_) })
    if ($missingSuites.Count -gt 0) {
        throw "Live shard import is missing expected Live/Recovery suite result(s): $($missingSuites -join ', ')"
    }

    $getFileHash = {
        param([string]$Path)
        $algorithm = [Security.Cryptography.SHA256]::Create()
        try {
            $bytes = [IO.File]::ReadAllBytes($Path)
            return [BitConverter]::ToString($algorithm.ComputeHash($bytes)).Replace('-', '')
        } finally {
            $algorithm.Dispose()
        }
    }
    $destinationSourceHashes = @{}
    $importedResultBySuite = @{}
    $logsCopied = 0
    $artifactsCopied = 0
    $typeEvidenceImported = 0
    $typeEvidenceDeduplicated = 0
    foreach ($shardPlan in $shardPlans) {
        $shardFull = [string]$shardPlan.ShardRoot
        $shardPrefix = $shardFull + [IO.Path]::DirectorySeparatorChar

        foreach ($plan in @($shardPlan.Records)) {
            $destinationLog = Join-Path $masterFull ([string]$plan.LogName)
            if (Test-Path -LiteralPath $destinationLog) {
                if (-not (Test-Path -LiteralPath $destinationLog -PathType Leaf)) {
                    throw "Cannot copy Live shard log '$($plan.LogName)': master output path is not a file: $destinationLog"
                }
                if ((& $getFileHash ([string]$plan.LogSource)) -ne (& $getFileHash $destinationLog)) {
                    throw "Conflicting Live shard log '$($plan.LogName)' for suite '$($plan.SuiteId)': master output already contains different content at $destinationLog"
                }
            } else {
                Copy-Item -LiteralPath ([string]$plan.LogSource) -Destination $destinationLog
                $logsCopied++
            }
        }

        $pendingDirectories = [Collections.Generic.Queue[string]]::new()
        $pendingDirectories.Enqueue($shardFull)
        while ($pendingDirectories.Count -gt 0) {
            $currentDirectory = $pendingDirectories.Dequeue()
            $isShardRoot = $currentDirectory.Equals($shardFull, [StringComparison]::OrdinalIgnoreCase)
            foreach ($child in @(Get-ChildItem -LiteralPath $currentDirectory -Force | Sort-Object Name)) {
                $relative = $child.FullName.Substring($shardFull.Length).TrimStart([IO.Path]::DirectorySeparatorChar, [IO.Path]::AltDirectorySeparatorChar)
                if ($child.PSIsContainer) {
                    if ($isShardRoot -and $child.Name -in @('runner-state', 'type-evidence')) { continue }
                    $destinationDirectory = Join-Path $masterFull $relative
                    if (Test-Path -LiteralPath $destinationDirectory) {
                        if (-not (Test-Path -LiteralPath $destinationDirectory -PathType Container)) {
                            throw "Conflicting Live shard artifact directory '$relative' from shard '$shardFull': master path exists and is not a directory."
                        }
                    } else {
                        New-Item -ItemType Directory -Path $destinationDirectory -Force | Out-Null
                    }
                    $pendingDirectories.Enqueue($child.FullName)
                } else {
                    $destinationFile = Join-Path $masterFull $relative
                    if (Test-Path -LiteralPath $destinationFile) {
                        if (-not (Test-Path -LiteralPath $destinationFile -PathType Leaf)) {
                            throw "Conflicting Live shard artifact '$relative' from shard '$shardFull': master path exists and is not a file."
                        }
                        if ((& $getFileHash $child.FullName) -ne (& $getFileHash $destinationFile)) {
                            throw "Conflicting Live shard artifact '$relative' from shard '$shardFull': master output already contains different content."
                        }
                    } else {
                        $destinationParent = Split-Path -Parent $destinationFile
                        if (-not (Test-Path -LiteralPath $destinationParent -PathType Container)) {
                            New-Item -ItemType Directory -Path $destinationParent -Force | Out-Null
                        }
                        Copy-Item -LiteralPath $child.FullName -Destination $destinationFile
                        $artifactsCopied++
                    }
                }
            }
        }

        $shardEvidenceDirectory = Join-Path $shardFull 'type-evidence'
        $evidenceMap = @{}
        if (Test-Path -LiteralPath $shardEvidenceDirectory -PathType Container) {
            foreach ($file in @(Get-ChildItem -LiteralPath $shardEvidenceDirectory -File -Filter '*.json' | Sort-Object Name)) {
                $oldRepoRelative = (Get-RepoRelativePath $workspaceFull $file.FullName).Replace('\', '/')
                try {
                    $artifact = Get-Content -LiteralPath $file.FullName -Raw | ConvertFrom-Json
                } catch {
                    throw "Live shard type evidence is not valid JSON: $($file.FullName): $($_.Exception.Message)"
                }
                $sourceHash = & $getFileHash $file.FullName
                $destinationName = $file.Name
                $destinationPath = Join-Path $typeEvidenceFull $destinationName
                $deduplicated = $false
                $collision = 0
                while (Test-Path -LiteralPath $destinationPath) {
                    if (Test-Path -LiteralPath $destinationPath -PathType Leaf) {
                        if ($destinationSourceHashes.ContainsKey($destinationPath)) {
                            if ($destinationSourceHashes[$destinationPath] -eq $sourceHash) {
                                $deduplicated = $true
                                break
                            }
                        } elseif ((& $getFileHash $destinationPath) -eq $sourceHash) {
                            $destinationSourceHashes[$destinationPath] = $sourceHash
                            $deduplicated = $true
                            break
                        }
                    }
                    $collision++
                    $destinationName = '{0}-import-{1}{2}' -f $file.BaseName, $collision, $file.Extension
                    $destinationPath = Join-Path $typeEvidenceFull $destinationName
                }
                $masterRepoRelative = (Get-RepoRelativePath $workspaceFull $destinationPath).Replace('\', '/')
                if (-not $deduplicated) {
                    $originalArtifactPath = $null
                    $hasArtifactPath = $false
                    if ($null -ne $artifact -and $artifact -is [pscustomobject] -and $null -ne $artifact.PSObject.Properties['artifact_path']) {
                        $hasArtifactPath = $true
                        $originalArtifactPath = [string]$artifact.artifact_path
                        $artifact.artifact_path = $masterRepoRelative
                    }
                    if ($hasArtifactPath) {
                        $json = ConvertTo-Json -InputObject $artifact -Depth 64
                        [IO.File]::WriteAllText($destinationPath, $json, [Text.UTF8Encoding]::new($false))
                    } else {
                        Copy-Item -LiteralPath $file.FullName -Destination $destinationPath
                    }
                    $destinationSourceHashes[$destinationPath] = $sourceHash
                    $typeEvidenceImported++
                    if ($hasArtifactPath -and -not [string]::IsNullOrWhiteSpace($originalArtifactPath)) {
                        $originalKey = $originalArtifactPath.Replace('\', '/')
                        if (-not $evidenceMap.ContainsKey($originalKey)) { $evidenceMap[$originalKey] = $masterRepoRelative }
                    }
                } else {
                    $typeEvidenceDeduplicated++
                }
                if (-not $evidenceMap.ContainsKey($oldRepoRelative)) { $evidenceMap[$oldRepoRelative] = $masterRepoRelative }
            }
        }

        foreach ($plan in @($shardPlan.Records)) {
            $result = $plan.Result
            $suiteId = [string]$plan.SuiteId
            $rewrittenArtifacts = [Collections.Generic.List[string]]::new()
            $existingEvidenceArtifacts = if ($null -ne $result.PSObject.Properties['evidence_artifacts']) { $result.evidence_artifacts } else { $null }
            foreach ($artifactPath in @($existingEvidenceArtifacts)) {
                if ($null -eq $artifactPath) { continue }
                $oldKey = ([string]$artifactPath).Replace('\', '/')
                if (-not $evidenceMap.ContainsKey($oldKey)) {
                    throw "Live shard suite '$suiteId' references evidence artifact '$artifactPath' that was not imported from shard '$shardFull' type-evidence."
                }
                $rewrittenArtifacts.Add([string]$evidenceMap[$oldKey])
            }
            $rewrittenArtifactArray = [string[]]$rewrittenArtifacts.ToArray()
            $result | Add-Member -NotePropertyName evidence_artifacts -NotePropertyValue $rewrittenArtifactArray -Force
            $importedResultBySuite[$suiteId] = $result
        }
    }

    foreach ($expectedId in @($ExpectedSuiteIds)) {
        $suiteId = [string]$expectedId
        if (-not $importedResultBySuite.ContainsKey($suiteId)) {
            throw "Live shard import did not produce a result for expected suite '$suiteId'."
        }
        $Results.Add($importedResultBySuite[$suiteId]) | Out-Null
    }
    return [pscustomobject]@{
        suite_count = @($ExpectedSuiteIds).Count
        shard_count = $resolvedShards.Count
        logs_copied = $logsCopied
        artifacts_copied = $artifactsCopied
        type_evidence_imported = $typeEvidenceImported
        type_evidence_deduplicated = $typeEvidenceDeduplicated
    }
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
$liveRecoverySuites = @($suiteDefinitions | Where-Object { $_.mode -eq 'Live' -or $_.mode -eq 'Recovery' })
$selectedLiveSuites = $liveRecoverySuites
if ($null -ne $onlySuiteIdSet) {
    $selectedLiveSuites = @($liveRecoverySuites | Where-Object { $onlySuiteIdSet.Contains([string]$_.id) })
}

Push-Location $root
try {
    $script:runnerPlannedSuiteCount = 1 + @($selectedLiveSuites).Count
    if ($LiveShard) {
        $script:runnerPlannedSuiteCount = @($selectedLiveSuites).Count
    }
    Write-RunnerHeartbeat -Force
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
    # evidence. It never supplies live source/sink evidence. A Live shard runs
    # only its selected Live/Recovery suites; the importing master runs the
    # offline workspace and imports the shards' fresh live evidence.
    $offlineSuite = $suiteDefinitions | Where-Object { $_.id -eq 'offline-workspace' } | Select-Object -First 1
    if ($null -eq $offlineSuite) {
        $offlineSuite = [pscustomobject]@{
            id = 'offline-workspace'; mode = 'Offline'; category = 'offline'; args = @('test', '--workspace', '--locked')
            required_env = @(); required_for_live_qualified = $false; databases = @(); source_fixtures = @()
        }
    }
    if (-not $LiveShard) {
        Run-Suite $offlineSuite @() $true
    }

    Set-RunEnvironment 'CDC_TYPE_QUALIFICATION_ARTIFACT_DIR' $typeEvidenceDirectory
    if ($ImportLiveShardDirectory.Count -gt 0) {
        $shardImportSummary = Import-LiveShardDirectories `
            -ShardDirectories @($resolvedImportShardDirectories) `
            -ExpectedSuiteIds @($selectedLiveSuites | ForEach-Object { [string]$_.id }) `
            -MasterOutputDirectory $out `
            -TypeEvidenceDirectory $typeEvidenceDirectory `
            -WorkspaceRoot $root `
            -Results $results
        Write-Output ("Imported live shard suites: {0} from {1} shard(s); logs copied: {2}; other artifacts copied: {3}; type evidence imported: {4}; type evidence deduplicated: {5}" -f `
            $shardImportSummary.suite_count, $shardImportSummary.shard_count, $shardImportSummary.logs_copied, `
            $shardImportSummary.artifacts_copied, $shardImportSummary.type_evidence_imported, $shardImportSummary.type_evidence_deduplicated)
        Write-RunnerHeartbeat -Force
    } else {
        foreach ($suite in $selectedLiveSuites) {
            $execute = ([string]$suite.mode -eq 'Recovery') -or $Live
            Run-Suite $suite (Add-DatabaseEnvironment $suite) $execute
        }
    }

    if ($LiveShard) {
        # Optional suites without configured independent targets legitimately
        # report REQUIRES_LIVE. Match the normal run's failure classification
        # (FAIL/TIMEOUT); required-suite PASS coverage is enforced by the
        # importing master and its existing qualification gates.
        $shardFailures = @($results | Where-Object { [string]$_.status -in @('FAIL', 'TIMEOUT') })
        $shardFailed = $shardFailures.Count -gt 0 -or -not $Live
        $script:runnerState = if ($shardFailed) { 'failed' } else { 'completed' }
        Write-RunnerHeartbeat -Force
        if ($shardFailed) {
            Write-Output ("Live shard completed with non-PASS suites: {0}" -f (@($shardFailures | ForEach-Object { [string]$_.id }) -join ', '))
            exit 1
        }
        Write-Output ("Live shard completed: {0} suite(s); output: {1}" -f @($results).Count, $out)
        return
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
            $artifact.artifact_path = (Get-RepoRelativePath $root $destinationPath).Replace('\', '/')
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
            $artifact.artifact_path = (Get-RepoRelativePath $root $destinationPath).Replace('\', '/')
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
        $script:runnerPlannedSuiteCount++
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
    $script:runnerPlannedSuiteCount++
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
            if ($null -ne $offlineResult -and $offlineResult.status -in @('FAIL', 'TIMEOUT')) {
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
            } elseif (@($sourceEvidence | Where-Object { $_.status -in @('FAIL', 'TIMEOUT') }).Count -gt 0) {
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
            } elseif ($sourceEvidenceStatus -eq 'FAIL' -or ($null -ne $sinkEvidence -and $sinkEvidence.status -in @('FAIL', 'TIMEOUT'))) {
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
        $status = if (@($statuses | Where-Object { $_ -in @('FAIL', 'TIMEOUT') }).Count -gt 0) {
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
        $status = if (@($suiteStatuses | Where-Object { $_ -in @('FAIL', 'TIMEOUT') }).Count -gt 0) {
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
    $suiteFailures = @($results | Where-Object { $_.status -in @('FAIL', 'TIMEOUT') })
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
    $script:runnerState = if ($failed) { 'failed' } else { 'completed' }
    Write-RunnerHeartbeat -Force
    if ($failed) { exit 1 }
} finally {
    if ($script:runnerState -eq 'running') { $script:runnerState = 'failed' }
    $script:runnerCurrentSuite = $null
    $script:runnerCurrentSuiteStartedAtUtc = $null
    Write-RunnerHeartbeat -Force
    Pop-Location
    foreach ($name in $previous.Keys) {
        [Environment]::SetEnvironmentVariable($name, $previous[$name], 'Process')
    }
}
