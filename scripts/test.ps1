# Requires PowerShell 5.1+ and Cargo. No extra PowerShell modules.
[CmdletBinding()]
param(
    [switch]$Live,
    [ValidateSet('All', 'Read', 'ChangeEvent', 'Sql', 'Web')]
    [string]$Stage = 'All',
    [string[]]$Database = @('all'),
    [string[]]$SuiteId = @(),
    [string]$ConfigFile = '',
    [switch]$List,
    [ValidateRange(0, 2147483647)]
    [int]$SuiteTimeoutMinutes = 0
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
if (Test-Path -LiteralPath $out) {
    throw "Test output directory already exists; refusing to reuse it: $out"
}
New-Item -ItemType Directory -Path $out -Force | Out-Null
$oldArtifacts = [Environment]::GetEnvironmentVariable('CDC_TEST_ARTIFACT_DIR', 'Process')
$oldTypeEvidenceArtifacts = [Environment]::GetEnvironmentVariable('CDC_TYPE_QUALIFICATION_ARTIFACT_DIR', 'Process')
$env:CDC_TEST_ARTIFACT_DIR = $out
$env:CDC_TYPE_QUALIFICATION_ARTIFACT_DIR = Join-Path $out 'type-evidence'
$results = [Collections.Generic.List[object]]::new()
$importedConfigKeys = @()
$secrets = @()
$runStartedAtUtc = [DateTime]::UtcNow
$runnerStateDirectory = Join-Path $out 'runner-state'
$suiteResultsDirectory = Join-Path $runnerStateDirectory 'suite-results'
New-Item -ItemType Directory -Path $suiteResultsDirectory -Force | Out-Null
$heartbeatPath = Join-Path $runnerStateDirectory 'heartbeat.json'
$script:runId = $runId
$script:runnerScriptName = 'test.ps1'
$script:runnerState = 'running'
$script:runnerStartedAtUtc = $runStartedAtUtc
$script:runnerCurrentSuite = $null
$script:runnerCurrentSuiteStartedAtUtc = $null
$script:runnerLastOutputAtUtc = $null
$script:runnerLastHeartbeatWriteUtc = [DateTime]::MinValue
$script:runnerHeartbeatPath = $heartbeatPath
$script:runnerSuiteResultsDirectory = $suiteResultsDirectory
$script:runnerPlannedSuiteCount = $selected.Count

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

Push-Location $root
try {
    Write-RunnerHeartbeat -Force
    if ($Live -and (Test-Path -LiteralPath $configPath)) {
        $importedConfigKeys = @(Import-TestConfig -Path $configPath)
    }
    $secrets = @(Get-ChildItem Env: | Where-Object {
        $_.Name -match '^(CDC_MYSQL|PG_CDC(16|17)?)_.*PASSWORD$' -and $_.Value
    } | ForEach-Object { $_.Value })
    foreach ($suite in $selected) {
        $suiteStartedAtUtc = [DateTime]::UtcNow
        $timer = [Diagnostics.Stopwatch]::StartNew()
        $log = Join-Path $out "$($suite.id).log"
        $status = 'PASS'
        $detail = ''
        $blockingPrerequisite = $null
        $missing = @($suite.required_env | Where-Object { -not [Environment]::GetEnvironmentVariable($_, 'Process') })
        $exitCode = -1
        $lines = [Collections.Generic.List[string]]::new()
        $timedOut = $false
        $logWriter = $null
        $script:runnerCurrentSuite = [string]$suite.id
        $script:runnerCurrentSuiteStartedAtUtc = $suiteStartedAtUtc
        $script:runnerLastOutputAtUtc = $null
        Write-RunnerHeartbeat -Force
        try {
            $logWriter = New-Object System.IO.StreamWriter($log, $false, [Text.UTF8Encoding]::new($false))
            $logWriter.AutoFlush = $true
            if ($missing.Count) {
                $status = 'REQUIRES_LIVE'
                $detail = "Missing environment: $($missing -join ', ')"
                $lines.Add($detail)
                $logWriter.WriteLine($detail)
                $logWriter.Flush()
            } else {
                $arguments = @($suite.args)
                # Run each registered suite once even when it covers both Read and ChangeEvent.
                $timeoutSeconds = if ($SuiteTimeoutMinutes -gt 0) { [double]$SuiteTimeoutMinutes * 60.0 } else { 0.0 }
                $runState = @{
                    ExitCode = $null
                    TimedOut = $false
                    TreeTerminated = $true
                }
                $cargoCommand = Get-Command cargo -CommandType Application -ErrorAction Stop | Select-Object -First 1
                $cargoPath = $cargoCommand.Path
                if ([string]::IsNullOrWhiteSpace($cargoPath)) { $cargoPath = $cargoCommand.Source }
                Invoke-RunnerCargoProcess -FilePath ([string]$cargoPath) -Arguments $arguments `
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
            if ($suite.id -match '^postgresql_(15|16|17)\.postgis_(spatial|native_sink)$' -and
                @($lines | Where-Object { $_ -match 'pg_available_extensions has no postgis entry' }).Count -gt 0) {
                $blockingPrerequisite = 'POSTGIS_SERVER_PACKAGE_MISSING'
                $detail = 'PostGIS server package is missing from this PostgreSQL instance; native spatial qualification remains unverified.'
            }
            $lines.Add($detail)
            if ($null -ne $logWriter) {
                try {
                    $logWriter.WriteLine($detail)
                    $logWriter.Flush()
                } catch { }
            }
        } finally {
            $timer.Stop()
            if ($null -ne $logWriter) {
                try { $logWriter.Dispose() } catch { }
                $logWriter = $null
            }
            $stageDatabases = [ordered]@{}
            foreach ($part in @($suite.stages | Where-Object { $_ -in $stages })) {
                $stageDatabases[$part] = @(Get-SuiteStageDatabases -Suite $suite -StageName $part |
                    Where-Object { $_ -in $databases })
            }
            $record = [pscustomobject]@{
            suite=$suite.id; mode=$suite.mode
            databases=@($suite.databases | Where-Object { $_ -in $databases })
            stages=@($suite.stages | Where-Object { $_ -in $stages })
            stage_databases=[pscustomobject]$stageDatabases; status=$status
            seconds=[math]::Round($timer.Elapsed.TotalSeconds,2); exit_code=$exitCode; detail=$detail
            blocking_prerequisite=$blockingPrerequisite; log=$log
            }
            $results.Add($record)
            Write-RunnerSuiteResult -Record $record -StartedAt $suiteStartedAtUtc -FinishedAt ([DateTime]::UtcNow) `
                -ElapsedSeconds $timer.Elapsed.TotalSeconds -TimedOut $timedOut -Resumed $false -Detail $detail
            $script:runnerCurrentSuite = $null
            $script:runnerCurrentSuiteStartedAtUtc = $null
            Write-RunnerHeartbeat -Force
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
                    elseif (@($checks | Where-Object { $_.status -in @('FAIL', 'TIMEOUT') }).Count) { 'FAIL' }
                    elseif (@($checks | Where-Object status -eq 'REQUIRES_LIVE').Count) { 'REQUIRES_LIVE' }
                    elseif ($checks.Count) { 'PASS' }
                    elseif ($registered.Count) { 'REQUIRES_LIVE' }
                    elseif ($mode -eq 'Local' -and $part -eq 'Read') { 'REQUIRES_LIVE' }
                    else { 'MISSING_TEST' }
            }
            [pscustomobject]@{ Database=$db; Stage=$part; Local=$states.Local; Live=$states.Live }
        }
    })
    $failed = @($results | Where-Object { $_.status -in @('FAIL', 'TIMEOUT') }).Count -gt 0 -or
        @($coverage | Where-Object { $_.Local -eq 'MISSING_TEST' -or $_.Live -eq 'MISSING_TEST' }).Count -gt 0
    $report = [ordered]@{ run_id=$runId; live=[bool]$Live; success=(-not $failed); coverage=$coverage; results=@($results.ToArray()) }
    $report | ConvertTo-Json -Depth 10 | Set-Content -LiteralPath (Join-Path $out 'summary.json') -Encoding UTF8
    $coverage | Format-Table -AutoSize | Out-Host
    Write-Host "Report: $out\summary.json"
    $script:runnerState = if ($failed) { 'failed' } else { 'completed' }
    Write-RunnerHeartbeat -Force
    if ($failed) { exit 1 }
} finally {
    if ($script:runnerState -eq 'running') { $script:runnerState = 'failed' }
    $script:runnerCurrentSuite = $null
    $script:runnerCurrentSuiteStartedAtUtc = $null
    Write-RunnerHeartbeat -Force
    Pop-Location
    [Environment]::SetEnvironmentVariable('CDC_TEST_ARTIFACT_DIR', $oldArtifacts, 'Process')
    [Environment]::SetEnvironmentVariable('CDC_TYPE_QUALIFICATION_ARTIFACT_DIR', $oldTypeEvidenceArtifacts, 'Process')
    foreach ($name in $importedConfigKeys) {
        Remove-Item -LiteralPath "Env:$name" -ErrorAction SilentlyContinue
    }
}
