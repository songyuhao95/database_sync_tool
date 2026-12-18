#requires -Version 5.1
# Read-only status check for the CDC tunnel watchdog and its six ssh children.
# Outputs only local PIDs/ports/states; exits 0 only if all six tunnels are usable.
Set-StrictMode -Version 2.0
$ErrorActionPreference = 'Continue'

$TunnelDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$WatchdogPidPath = Join-Path $TunnelDir 'watchdog.pid'
$StatusPath = Join-Path $TunnelDir 'status.json'
$Ports = @(33061, 33062, 33063, 54321, 54322, 54323)

function Test-LocalTcp {
    param([int]$Port, [int]$TimeoutMs = 1000)
    $client = New-Object System.Net.Sockets.TcpClient
    try {
        $iar = $client.BeginConnect('127.0.0.1', $Port, $null, $null)
        if (-not $iar.AsyncWaitHandle.WaitOne($TimeoutMs)) { return $false }
        $client.EndConnect($iar)
        return $true
    } catch {
        return $false
    } finally {
        try { $client.Close() } catch { }
    }
}

$watchdogPid = 0
$watchdogAlive = $false
if (Test-Path -LiteralPath $WatchdogPidPath) {
    try {
        $raw = Get-Content -LiteralPath $WatchdogPidPath -ErrorAction Stop | Select-Object -First 1
        $watchdogPid = [int]$raw.Trim()
        if ($watchdogPid -gt 0) {
            $wp = Get-Process -Id $watchdogPid -ErrorAction SilentlyContinue
            if ($wp) {
                $ci = Get-CimInstance Win32_Process -Filter "ProcessId=$watchdogPid" -ErrorAction SilentlyContinue
                if ($ci -and $ci.CommandLine -and ($ci.CommandLine -match 'watch-tunnel\.ps1')) { $watchdogAlive = $true }
            }
        }
    } catch { }
}

$statusByPort = @{}
if (Test-Path -LiteralPath $StatusPath) {
    try {
        $st = Get-Content -LiteralPath $StatusPath -Raw -ErrorAction Stop | ConvertFrom-Json
        foreach ($t in $st.tunnels) { $statusByPort[[int]$t.localPort] = $t }
    } catch { }
}

Write-Output ("watchdogPid={0} running={1}" -f $(if ($watchdogPid -gt 0) { $watchdogPid } else { 'none' }), $watchdogAlive)
Write-Output 'localPort  sshPid  sshAlive  portConnect  restarts  state'
$allOk = $watchdogAlive
foreach ($port in $Ports) {
    $sshPid = 0
    $pidFile = Join-Path $TunnelDir "ssh-$port.pid"
    if (Test-Path -LiteralPath $pidFile) {
        try {
            $r = Get-Content -LiteralPath $pidFile -ErrorAction Stop | Select-Object -First 1
            $sshPid = [int]$r.Trim()
        } catch { $sshPid = 0 }
    }
    if ($sshPid -eq 0 -and $statusByPort.ContainsKey($port)) {
        $sshPid = [int]$statusByPort[$port].sshPid
    }
    $sshAlive = $false
    if ($sshPid -gt 0) {
        $sp = Get-Process -Id $sshPid -ErrorAction SilentlyContinue
        if ($sp -and $sp.ProcessName -eq 'ssh') { $sshAlive = $true }
    }
    $portOk = Test-LocalTcp -Port $port
    $restarts = 0
    $state = 'unknown'
    if ($statusByPort.ContainsKey($port)) {
        $restarts = [int]$statusByPort[$port].restarts
        $state = [string]$statusByPort[$port].state
    }
    $ok = $sshAlive -and $portOk
    if (-not $ok) { $allOk = $false }
    Write-Output ("{0,-10} {1,-7} {2,-9} {3,-12} {4,-9} {5}" -f $port, $(if ($sshPid -gt 0) { $sshPid } else { '-' }), $sshAlive, $portOk, $restarts, $state)
}
if ($allOk) {
    Write-Output 'RESULT: READY (6/6 local forwards alive and accepting TCP)'
    exit 0
}
Write-Output 'RESULT: NOT READY'
exit 1
