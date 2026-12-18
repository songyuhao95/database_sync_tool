#requires -Version 5.1
# Gracefully stop the CDC tunnel watchdog and any remaining ssh children it owns.
# Only processes recorded in scripts/tunnel/*.pid and matching the expected
# watchdog/ssh command shape are terminated. No connection inputs are touched.
param(
    [int]$GraceSeconds = 10
)
Set-StrictMode -Version 2.0
$ErrorActionPreference = 'Continue'

$TunnelDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$WatchdogPidPath = Join-Path $TunnelDir 'watchdog.pid'
$StopFlagPath = Join-Path $TunnelDir 'stop.flag'
$StatusPath = Join-Path $TunnelDir 'status.json'

function Test-IsTunnelWatchdog {
    param([int]$ProcessId)
    $p = Get-Process -Id $ProcessId -ErrorAction SilentlyContinue
    if (-not $p) { return $false }
    $ci = Get-CimInstance Win32_Process -Filter "ProcessId=$ProcessId" -ErrorAction SilentlyContinue
    if ($ci -and $ci.CommandLine -and ($ci.CommandLine -match 'watch-tunnel\.ps1')) { return $true }
    return $false
}

$watchdogPid = 0
if (Test-Path -LiteralPath $WatchdogPidPath) {
    try {
        $raw = Get-Content -LiteralPath $WatchdogPidPath -ErrorAction Stop | Select-Object -First 1
        $watchdogPid = [int]$raw.Trim()
    } catch { $watchdogPid = 0 }
}

if ($watchdogPid -gt 0 -and (Test-IsTunnelWatchdog -ProcessId $watchdogPid)) {
    Set-Content -LiteralPath $StopFlagPath -Value 'stop' -Encoding ASCII
    $deadline = (Get-Date).AddSeconds($GraceSeconds)
    while ((Get-Date) -lt $deadline) {
        if (-not (Test-IsTunnelWatchdog -ProcessId $watchdogPid)) { break }
        Start-Sleep -Milliseconds 250
    }
    if (Test-IsTunnelWatchdog -ProcessId $watchdogPid) {
        Write-Output "Watchdog pid=$watchdogPid did not stop within ${GraceSeconds}s; forcing termination."
        Stop-Process -Id $watchdogPid -Force -ErrorAction SilentlyContinue
        Start-Sleep -Milliseconds 500
    } else {
        Write-Output "Watchdog pid=$watchdogPid stopped gracefully."
    }
} else {
    Write-Output 'No live watchdog recorded.'
}

# Fallback cleanup: terminate any ssh children still recorded in PID files.
$remaining = 0
Get-ChildItem -LiteralPath $TunnelDir -Filter 'ssh-*.pid' -ErrorAction SilentlyContinue | ForEach-Object {
    $file = $_.FullName
    $childPid = 0
    try {
        $r = Get-Content -LiteralPath $file -ErrorAction Stop | Select-Object -First 1
        $childPid = [int]$r.Trim()
    } catch { $childPid = 0 }
    if ($childPid -gt 0) {
        $sp = Get-Process -Id $childPid -ErrorAction SilentlyContinue
        if ($sp -and $sp.ProcessName -eq 'ssh') {
            $cmd = (Get-CimInstance Win32_Process -Filter "ProcessId=$childPid" -ErrorAction SilentlyContinue).CommandLine
            if ($cmd -and ($cmd -match '-N' -and $cmd -match '127\.0\.0\.1:\d+:')) {
                Stop-Process -Id $childPid -Force -ErrorAction SilentlyContinue
                Write-Output "Stopped leftover ssh child pid=$childPid"
                $remaining++
            }
        }
    }
    Remove-Item -LiteralPath $file -Force -ErrorAction SilentlyContinue
}

Remove-Item -LiteralPath $StopFlagPath -Force -ErrorAction SilentlyContinue
Remove-Item -LiteralPath $WatchdogPidPath -Force -ErrorAction SilentlyContinue
Remove-Item -LiteralPath $StatusPath -Force -ErrorAction SilentlyContinue
Get-ChildItem -LiteralPath $TunnelDir -Filter 'ssh-*.pid' -ErrorAction SilentlyContinue | Remove-Item -Force -ErrorAction SilentlyContinue
Get-ChildItem -LiteralPath $TunnelDir -Filter 'ssh-stdout-*.tmp' -ErrorAction SilentlyContinue | Remove-Item -Force -ErrorAction SilentlyContinue

# Final sanity check: report any of the six ports that are still listening.
$portsStillListening = @()
$listening = @{}
try {
    foreach ($ep in [System.Net.NetworkInformation.IPGlobalProperties]::GetIPGlobalProperties().GetActiveTcpListeners()) {
        $listening[[int]$ep.Port] = $true
    }
} catch { }
foreach ($port in @(33061, 33062, 33063, 54321, 54322, 54323)) {
    if ($listening.ContainsKey($port)) { $portsStillListening += $port }
}
if ($portsStillListening.Count -eq 0) {
    Write-Output 'Stopped: no listener remains on the six local tunnel ports.'
    exit 0
}
Write-Output "Warning: listener(s) still present on local port(s): $($portsStillListening -join ', ')"
exit 1
