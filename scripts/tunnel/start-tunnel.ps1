#requires -Version 5.1
# Start the CDC tunnel watchdog detached in a hidden window and wait for readiness.
# Contains no connection credentials. Logs only local states/PIDs.
param(
    [int]$ReadyTimeoutSeconds = 45
)
Set-StrictMode -Version 2.0
$ErrorActionPreference = 'Stop'

$TunnelDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$Watchdog = Join-Path $TunnelDir 'watch-tunnel.ps1'
$WatchdogPidPath = Join-Path $TunnelDir 'watchdog.pid'
$StatusPath = Join-Path $TunnelDir 'status.json'
$StopFlagPath = Join-Path $TunnelDir 'stop.flag'
$CheckScript = Join-Path $TunnelDir 'check-tunnel.ps1'
$Ports = @(33061, 33062, 33063, 54321, 54322, 54323)

function Test-WatchdogProcess {
    param([int]$WatchdogPid)
    $p = Get-Process -Id $WatchdogPid -ErrorAction SilentlyContinue
    if (-not $p) { return $false }
    $ci = Get-CimInstance Win32_Process -Filter "ProcessId=$WatchdogPid" -ErrorAction SilentlyContinue
    if ($ci -and $ci.CommandLine -and ($ci.CommandLine -match 'watch-tunnel\.ps1')) { return $true }
    return $false
}

function Get-RecordedWatchdogPid {
    if (-not (Test-Path -LiteralPath $WatchdogPidPath)) { return 0 }
    try {
        $raw = Get-Content -LiteralPath $WatchdogPidPath -ErrorAction Stop | Select-Object -First 1
        return [int]$raw.Trim()
    } catch { return 0 }
}

$existing = Get-RecordedWatchdogPid
if ($existing -gt 0 -and (Test-WatchdogProcess -WatchdogPid $existing)) {
    Write-Output "Watchdog already running (pid=$existing)."
    & $CheckScript
    exit $LASTEXITCODE
}

# No live watchdog: clean stale runtime files, but never touch connection inputs.
Remove-Item -LiteralPath $StopFlagPath -Force -ErrorAction SilentlyContinue
Remove-Item -LiteralPath $StatusPath -Force -ErrorAction SilentlyContinue
Remove-Item -LiteralPath $WatchdogPidPath -Force -ErrorAction SilentlyContinue
Get-ChildItem -LiteralPath $TunnelDir -Filter 'ssh-*.pid' -ErrorAction SilentlyContinue | Remove-Item -Force -ErrorAction SilentlyContinue
Get-ChildItem -LiteralPath $TunnelDir -Filter 'ssh-stdout-*.tmp' -ErrorAction SilentlyContinue | Remove-Item -Force -ErrorAction SilentlyContinue

# Preflight: confirm the six local forward ports are free.
$listeners = @{}
try {
    foreach ($ep in [System.Net.NetworkInformation.IPGlobalProperties]::GetIPGlobalProperties().GetActiveTcpListeners()) {
        $listeners[[int]$ep.Port] = $true
    }
} catch { }
$conflicts = @($Ports | Where-Object { $listeners.ContainsKey($_) })
if ($conflicts.Count -gt 0) {
    Write-Output "Cannot start: local port(s) already in use: $($conflicts -join ', ')"
    exit 1
}

$psExe = Join-Path $env:SystemRoot 'System32\WindowsPowerShell\v1.0\powershell.exe'
$argStr = "-NoProfile -NonInteractive -ExecutionPolicy Bypass -WindowStyle Hidden -File `"$Watchdog`""
$proc = Start-Process -FilePath $psExe -ArgumentList $argStr -WindowStyle Hidden -WorkingDirectory $TunnelDir -PassThru
Write-Output "Watchdog launch requested (pid=$($proc.Id)); waiting up to ${ReadyTimeoutSeconds}s for six tunnels..."

$deadline = (Get-Date).AddSeconds($ReadyTimeoutSeconds)
$ready = $false
while ((Get-Date) -lt $deadline) {
    Start-Sleep -Milliseconds 500
    if (-not (Get-Process -Id $proc.Id -ErrorAction SilentlyContinue)) { break }
    if (Test-Path -LiteralPath $StatusPath) {
        try {
            $st = Get-Content -LiteralPath $StatusPath -Raw -ErrorAction Stop | ConvertFrom-Json
            if ([int]$st.watchdogPid -eq $proc.Id -and [bool]$st.ready) {
                $ready = $true
                break
            }
        } catch { }
    }
}

if ($ready) {
    Write-Output 'TUNNELS READY'
    & $CheckScript
    exit $LASTEXITCODE
}

Write-Output "NOT READY within ${ReadyTimeoutSeconds}s; the watchdog is left running and retrying."
if (Test-Path -LiteralPath $StatusPath) {
    try {
        $st = Get-Content -LiteralPath $StatusPath -Raw -ErrorAction Stop | ConvertFrom-Json
        foreach ($t in $st.tunnels) {
            Write-Output ("localPort={0} state={1} sshPid={2} restarts={3}" -f $t.localPort, $t.state, $t.sshPid, $t.restarts)
        }
    } catch { }
}
Write-Output "See log: $TunnelDir\watchdog.log"
exit 1
