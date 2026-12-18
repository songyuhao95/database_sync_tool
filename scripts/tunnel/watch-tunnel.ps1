#requires -Version 5.1
# CDC managed SSH local-port-forward watchdog.
# Security: this script contains no host, user, password or key material.
# It reads the existing VM/Linux.txt and scripts/test.txt in memory at startup,
# keeps connection details only in process memory, and logs only timestamps,
# states, PIDs and exit codes. The private key is referenced in place, never copied.
Set-StrictMode -Version 2.0
$ErrorActionPreference = 'Stop'

$script:TunnelDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$script:RepoRoot = (Resolve-Path -LiteralPath (Join-Path $script:TunnelDir '..\..')).Path
$script:LogPath = Join-Path $script:TunnelDir 'watchdog.log'
$script:StatusPath = Join-Path $script:TunnelDir 'status.json'
$script:WatchdogPidPath = Join-Path $script:TunnelDir 'watchdog.pid'
$script:StopFlagPath = Join-Path $script:TunnelDir 'stop.flag'
$script:RestartDelaySeconds = 3
$script:ProbeIntervalSeconds = 2
$script:UnresponsiveKillSeconds = 25
$script:LogMaxBytes = 1048576
$script:LogBackups = 2
$script:Specs = @(
    [pscustomobject]@{ LocalPort = 33061; Service = 'mysql57'; RemotePort = 3306 },
    [pscustomobject]@{ LocalPort = 33062; Service = 'mysql80'; RemotePort = 3306 },
    [pscustomobject]@{ LocalPort = 33063; Service = 'mysql84'; RemotePort = 3306 },
    [pscustomobject]@{ LocalPort = 54321; Service = 'pg15'; RemotePort = 5432 },
    [pscustomobject]@{ LocalPort = 54322; Service = 'pg16'; RemotePort = 5432 },
    [pscustomobject]@{ LocalPort = 54323; Service = 'pg17'; RemotePort = 5432 }
)
$script:ExitCode = 0
$script:Tunnels = @()

function Write-TunnelLog {
    param([string]$Level, [string]$Message)
    $ts = (Get-Date).ToString('yyyy-MM-ddTHH:mm:sszzz')
    $line = "$ts [$Level] $Message"
    try {
        if (Test-Path -LiteralPath $script:LogPath) {
            $fi = Get-Item -LiteralPath $script:LogPath -Force
            if ($fi.Length -ge $script:LogMaxBytes) {
                for ($i = $script:LogBackups - 1; $i -ge 1; $i--) {
                    $src = "$($script:LogPath).$i"
                    $dst = "$($script:LogPath).$($i + 1)"
                    if (Test-Path -LiteralPath $src) { Move-Item -LiteralPath $src -Destination $dst -Force }
                }
                Move-Item -LiteralPath $script:LogPath -Destination "$($script:LogPath).1" -Force
            }
        }
        Add-Content -LiteralPath $script:LogPath -Value $line -Encoding UTF8
    } catch { }
}

function Get-SshExecutable {
    $candidates = @(
        (Join-Path $env:SystemRoot 'System32\OpenSSH\ssh.exe'),
        'C:\Windows\System32\OpenSSH\ssh.exe'
    )
    foreach ($c in $candidates) {
        if (Test-Path -LiteralPath $c -PathType Leaf) { return $c }
    }
    $cmd = Get-Command 'ssh.exe' -ErrorAction SilentlyContinue
    if ($cmd) { return $cmd.Source }
    throw 'ssh-not-found'
}

function ConvertTo-QuotedArgument {
    param([string]$Value)
    if ($Value -match '[\s"]') {
        return '"' + ($Value -replace '"', '\"') + '"'
    }
    return $Value
}

# Parse the existing notes/config in memory only. Throws category-only messages.
function Read-ConnectionConfig {
    $linuxPath = Join-Path $script:RepoRoot 'VM\Linux.txt'
    $testPath = Join-Path $script:RepoRoot 'scripts\test.txt'
    foreach ($p in @($linuxPath, $testPath)) {
        if (-not (Test-Path -LiteralPath $p -PathType Leaf)) { throw 'config-file-missing' }
    }
    $linux = [System.IO.File]::ReadAllLines($linuxPath)

    $endpoint = $null
    foreach ($l in $linux) {
        $m = [regex]::Match($l.Trim(), '^(\d{1,3}(?:\.\d{1,3}){3}):(\d{1,5})$')
        if ($m.Success) {
            $endpoint = @{ Host = $m.Groups[1].Value; Port = [int]$m.Groups[2].Value }
            break
        }
    }
    if (-not $endpoint) { throw 'endpoint-parse-failed' }

    $keyPath = $null
    foreach ($l in $linux) {
        $t = $l.Trim()
        if ($t -match '^[A-Za-z]:\\' -and (Test-Path -LiteralPath $t -PathType Leaf)) { $keyPath = $t; break }
    }
    if (-not $keyPath) { throw 'private-key-not-found' }

    $user = $null
    for ($i = 0; $i -lt $linux.Length - 1; $i++) {
        if ($linux[$i].Trim() -match '^#\s*username\s*$') {
            $j = $i + 1
            while ($j -lt $linux.Length -and $linux[$j].Trim() -eq '') { $j++ }
            if ($j -lt $linux.Length -and $linux[$j].Trim() -match '^[A-Za-z0-9_.-]+$') { $user = $linux[$j].Trim() }
            break
        }
    }
    if (-not $user) { throw 'username-parse-failed' }

    $ns = $null
    for ($i = $linux.Length - 1; $i -ge 0; $i--) {
        $t = $linux[$i].Trim()
        if ($t -eq '') { continue }
        if ($t -match '^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$') { $ns = $t }
        break
    }
    if (-not $ns) { throw 'namespace-parse-failed' }

    # Validate the local forward ports declared in scripts/test.txt.
    $vars = @{}
    foreach ($l in [System.IO.File]::ReadAllLines($testPath)) {
        $m = [regex]::Match($l, '^\s*(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*?)\s*$')
        if ($m.Success) {
            $v = $m.Groups[2].Value.Trim()
            if ($v.Length -ge 2 -and (($v.StartsWith('"') -and $v.EndsWith('"')) -or ($v.StartsWith("'") -and $v.EndsWith("'")))) {
                $v = $v.Substring(1, $v.Length - 2)
            }
            $vars[$m.Groups[1].Value] = $v
        }
    }
    $declaredPorts = @{}
    foreach ($v in $vars.Values) {
        $n = 0
        if ([int]::TryParse($v, [ref]$n)) { $declaredPorts[$n] = $true }
    }
    foreach ($s in $script:Specs) {
        if (-not $declaredPorts.ContainsKey([int]$s.LocalPort)) { throw "local-port-not-declared-$($s.LocalPort)" }
    }
    $hostKeys = @($vars.Keys | Where-Object { $_ -match '(^|_)HOST$' })
    foreach ($hk in $hostKeys) {
        if (@('127.0.0.1', 'localhost') -notcontains $vars[$hk]) { throw 'configured-client-host-not-loopback' }
    }

    return @{ Endpoint = $endpoint; KeyPath = $keyPath; User = $user; Namespace = $ns }
}

function Invoke-SshCapture {
    param([hashtable]$Cfg, [string]$RemoteCommand, [int]$TimeoutMs = 20000)
    $sshExe = Get-SshExecutable
    $sshArgs = @(
        '-i', $Cfg.KeyPath,
        '-p', "$($Cfg.Endpoint.Port)",
        '-o', 'BatchMode=yes',
        '-o', 'StrictHostKeyChecking=accept-new',
        '-o', 'ConnectTimeout=8',
        '-o', 'IdentitiesOnly=yes',
        '-o', 'PreferredAuthentications=publickey',
        '-o', 'PasswordAuthentication=no',
        '-o', 'KbdInteractiveAuthentication=no',
        '-o', 'NumberOfPasswordPrompts=0',
        '-o', 'LogLevel=ERROR',
        "$($Cfg.User)@$($Cfg.Endpoint.Host)",
        $RemoteCommand
    )
    $argStr = ($sshArgs | ForEach-Object { ConvertTo-QuotedArgument $_ }) -join ' '
    $psi = New-Object System.Diagnostics.ProcessStartInfo
    $psi.FileName = $sshExe
    $psi.Arguments = $argStr
    $psi.UseShellExecute = $false
    $psi.CreateNoWindow = $true
    $psi.RedirectStandardOutput = $true
    $psi.RedirectStandardError = $true
    $p = New-Object System.Diagnostics.Process
    $p.StartInfo = $psi
    [void]$p.Start()
    $outTask = $p.StandardOutput.ReadToEndAsync()
    $errTask = $p.StandardError.ReadToEndAsync()
    if (-not $p.WaitForExit($TimeoutMs)) {
        try { $p.Kill() } catch { }
        return @{ Ok = $false; ExitCode = $null; StdOut = ''; Reason = 'timeout' }
    }
    $out = $outTask.Result
    [void]$errTask.Result
    return @{ Ok = ($p.ExitCode -eq 0); ExitCode = $p.ExitCode; StdOut = $out; Reason = 'exited' }
}

# Resolve the six in-cluster Service addresses at runtime via the test VM.
# Addresses stay in memory and are never logged or written to disk.
function Resolve-RemoteTargets {
    param([hashtable]$Cfg)
    $svcList = ($script:Specs | ForEach-Object { $_.Service }) -join ' '
    $remoteCmd = "kubectl -n $($Cfg.Namespace) get svc $svcList -o custom-columns=NAME:.metadata.name,IP:.spec.clusterIP,PORT:.spec.ports[0].port --no-headers"
    $r = Invoke-SshCapture -Cfg $Cfg -RemoteCommand $remoteCmd -TimeoutMs 20000
    if (-not $r.Ok) { return @{ Ok = $false; ExitCode = $r.ExitCode; Reason = $r.Reason } }
    $map = @{}
    foreach ($line in ($r.StdOut -split "`r?`n")) {
        $t = $line.Trim()
        if ($t -eq '') { continue }
        $parts = $t -split '\s+'
        if ($parts.Length -lt 3) { continue }
        $name = $parts[0]
        $ip = $parts[1]
        $port = 0
        if ($ip -notmatch '^\d{1,3}(\.\d{1,3}){3}$') { continue }
        if (-not [int]::TryParse($parts[2], [ref]$port)) { continue }
        $map[$name] = @{ IP = $ip; Port = $port }
    }
    foreach ($s in $script:Specs) {
        if (-not $map.ContainsKey($s.Service)) {
            return @{ Ok = $false; ExitCode = 0; Reason = "incomplete-$($map.Count)-of-$($script:Specs.Count)" }
        }
        if ($map[$s.Service].Port -ne [int]$s.RemotePort) {
            return @{ Ok = $false; ExitCode = 0; Reason = 'remote-port-mismatch' }
        }
    }
    return @{ Ok = $true; Map = $map }
}

function Start-SshChild {
    param([hashtable]$Cfg, [pscustomobject]$Tunnel)
    $sshExe = Get-SshExecutable
    $forward = "127.0.0.1:$($Tunnel.LocalPort):$($Tunnel.RemoteHost):$($Tunnel.RemotePort)"
    $sshArgs = @(
        '-N',
        '-L', $forward,
        '-i', $Cfg.KeyPath,
        '-p', "$($Cfg.Endpoint.Port)",
        '-o', 'ExitOnForwardFailure=yes',
        '-o', 'ServerAliveInterval=15',
        '-o', 'ServerAliveCountMax=3',
        '-o', 'BatchMode=yes',
        '-o', 'StrictHostKeyChecking=accept-new',
        '-o', 'IdentitiesOnly=yes',
        '-o', 'PreferredAuthentications=publickey',
        '-o', 'PasswordAuthentication=no',
        '-o', 'KbdInteractiveAuthentication=no',
        '-o', 'NumberOfPasswordPrompts=0',
        '-o', 'ConnectTimeout=10',
        '-o', 'TCPKeepAlive=yes',
        '-o', 'LogLevel=ERROR',
        "$($Cfg.User)@$($Cfg.Endpoint.Host)"
    )
    $argStr = ($sshArgs | ForEach-Object { ConvertTo-QuotedArgument $_ }) -join ' '
    # ssh -N writes nothing to stdout; stdout goes to an empty scratch file,
    # stderr (which may mention connection details) is discarded to NUL.
    $stdoutPath = Join-Path $script:TunnelDir "ssh-stdout-$($Tunnel.LocalPort).tmp"
    return Start-Process -FilePath $sshExe -ArgumentList $argStr -WindowStyle Hidden -RedirectStandardOutput $stdoutPath -RedirectStandardError 'NUL' -PassThru
}

function Test-LocalTcp {
    param([int]$Port, [int]$TimeoutMs = 800)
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

function Write-Status {
    param([hashtable]$State)
    $tunnelsOut = @()
    foreach ($t in $State.Tunnels) {
        $tunnelsOut += [ordered]@{
            localPort    = [int]$t.LocalPort
            sshPid       = [int]$t.SshPid
            state        = [string]$t.State
            ready        = [bool]$t.Ready
            restarts     = [int]$t.Restarts
            lastExitCode = $t.LastExitCode
        }
    }
    $notReady = @($State.Tunnels | Where-Object { -not $_.Ready }).Count
    $doc = [ordered]@{
        updatedAt           = (Get-Date).ToString('yyyy-MM-ddTHH:mm:sszzz')
        watchdogPid         = $PID
        ready               = [bool]($State.Resolved -and $notReady -eq 0)
        resolved            = [bool]$State.Resolved
        restartDelaySeconds = $script:RestartDelaySeconds
        tunnels             = $tunnelsOut
    }
    $json = $doc | ConvertTo-Json -Depth 5
    $tmp = "$($script:StatusPath).tmp"
    [System.IO.File]::WriteAllText($tmp, $json, (New-Object System.Text.UTF8Encoding($false)))
    Move-Item -LiteralPath $tmp -Destination $script:StatusPath -Force
}

$mutex = $null
$hasMutex = $false
try {
    $mutex = New-Object System.Threading.Mutex -ArgumentList @($false, 'Local\CDCTunnelWatchdog')
    try { $hasMutex = $mutex.WaitOne(0) } catch [System.Threading.AbandonedMutexException] { $hasMutex = $true }
    if (-not $hasMutex) { exit 0 }

    if (Test-Path -LiteralPath $script:StopFlagPath) { Remove-Item -LiteralPath $script:StopFlagPath -Force -ErrorAction SilentlyContinue }
    Set-Content -LiteralPath $script:WatchdogPidPath -Value $PID -Encoding ASCII
    Get-ChildItem -LiteralPath $script:TunnelDir -Filter 'ssh-*.pid' -ErrorAction SilentlyContinue | Remove-Item -Force -ErrorAction SilentlyContinue
    Get-ChildItem -LiteralPath $script:TunnelDir -Filter 'ssh-stdout-*.tmp' -ErrorAction SilentlyContinue | Remove-Item -Force -ErrorAction SilentlyContinue
    Write-TunnelLog 'INFO' "watchdog started pid=$PID"

    $cfg = $null
    try {
        $cfg = Read-ConnectionConfig
        Write-TunnelLog 'INFO' "config validated localPorts=$($script:Specs.Count)"
    } catch {
        Write-TunnelLog 'ERROR' "config validation failed category=$($_.Exception.Message)"
        throw
    }

    $tunnels = @()
    foreach ($s in $script:Specs) {
        $tunnels += [pscustomobject]@{
            LocalPort     = [int]$s.LocalPort
            Service       = [string]$s.Service
            RemotePort    = 0
            RemoteHost    = $null
            Process       = $null
            SshPid        = 0
            State         = 'pending'
            Ready         = $false
            Restarts      = 0
            LastExitCode  = $null
            NextStartAt   = [DateTime]::UtcNow
            UnreadySince  = $null
            LastProbeAt   = [DateTime]::MinValue
            ForcedKill    = $false
        }
    }
    $script:Tunnels = $tunnels
    $state = @{ Resolved = $false; Tunnels = $tunnels }
    $nextResolveAt = [DateTime]::UtcNow

    while ($true) {
        if (Test-Path -LiteralPath $script:StopFlagPath) { break }
        $now = [DateTime]::UtcNow

        if (-not $state.Resolved -and $now -ge $nextResolveAt) {
            $res = Resolve-RemoteTargets -Cfg $cfg
            if ($res.Ok) {
                foreach ($t in $tunnels) {
                    $target = $res.Map[$t.Service]
                    $t.RemoteHost = [string]$target.IP
                    $t.RemotePort = [int]$target.Port
                    $t.NextStartAt = $now
                }
                $state.Resolved = $true
                Write-TunnelLog 'INFO' "remote targets resolved count=$($tunnels.Count)"
            } else {
                Write-TunnelLog 'WARN' "remote target discovery failed exitCode=$($res.ExitCode) reason=$($res.Reason); retry in 5s"
                $nextResolveAt = $now.AddSeconds(5)
            }
        }

        foreach ($t in $tunnels) {
            if ($t.Process -ne $null) {
                $exited = $false
                $code = $null
                try {
                    $t.Process.Refresh()
                    $exited = $t.Process.HasExited
                    if ($exited) { $code = $t.Process.ExitCode }
                } catch { $exited = $true }
                if ($exited) {
                    $wasForced = $t.ForcedKill
                    if ($t.Ready) {
                        Write-TunnelLog 'WARN' "tunnel down localPort=$($t.LocalPort) sshPid=$($t.SshPid)"
                        $t.Ready = $false
                    }
                    $oldPid = $t.SshPid
                    $codeText = 'unknown'
                    if ($null -ne $code) { $codeText = "$code" }
                    if ($wasForced) {
                        Write-TunnelLog 'WARN' "ssh terminated localPort=$($t.LocalPort) pid=$oldPid exitCode=$codeText; restart in $($script:RestartDelaySeconds)s"
                    } else {
                        Write-TunnelLog 'WARN' "ssh exited localPort=$($t.LocalPort) pid=$oldPid exitCode=$codeText; restart in $($script:RestartDelaySeconds)s"
                    }
                    $t.LastExitCode = $code
                    $t.SshPid = 0
                    $t.Process = $null
                    $t.State = 'waiting'
                    $t.Ready = $false
                    $t.ForcedKill = $false
                    $t.UnreadySince = $null
                    $t.Restarts = [int]$t.Restarts + 1
                    $t.NextStartAt = $now.AddSeconds($script:RestartDelaySeconds)
                    Remove-Item -LiteralPath (Join-Path $script:TunnelDir "ssh-$($t.LocalPort).pid") -Force -ErrorAction SilentlyContinue
                    Remove-Item -LiteralPath (Join-Path $script:TunnelDir "ssh-stdout-$($t.LocalPort).tmp") -Force -ErrorAction SilentlyContinue
                }
            }

            if ($state.Resolved -and $t.Process -eq $null -and $now -ge $t.NextStartAt) {
                try {
                    $proc = Start-SshChild -Cfg $cfg -Tunnel $t
                    $t.Process = $proc
                    $t.SshPid = [int]$proc.Id
                    $t.State = 'starting'
                    $t.Ready = $false
                    $t.UnreadySince = $null
                    $t.LastProbeAt = [DateTime]::MinValue
                    $t.ForcedKill = $false
                    Set-Content -LiteralPath (Join-Path $script:TunnelDir "ssh-$($t.LocalPort).pid") -Value $proc.Id -Encoding ASCII
                    Write-TunnelLog 'INFO' "ssh started localPort=$($t.LocalPort) pid=$($proc.Id)"
                } catch {
                    Write-TunnelLog 'ERROR' "ssh start failed localPort=$($t.LocalPort) errorType=$($_.Exception.GetType().Name); retry in $($script:RestartDelaySeconds)s"
                    $t.NextStartAt = $now.AddSeconds($script:RestartDelaySeconds)
                }
            }

            if ($t.Process -ne $null -and $t.State -ne 'waiting') {
                if (($now - $t.LastProbeAt).TotalSeconds -ge $script:ProbeIntervalSeconds) {
                    $t.LastProbeAt = $now
                    $ok = Test-LocalTcp -Port $t.LocalPort
                    if ($ok) {
                        $t.UnreadySince = $null
                        if (-not $t.Ready) {
                            $t.Ready = $true
                            $t.State = 'ready'
                            Write-TunnelLog 'INFO' "tunnel ready localPort=$($t.LocalPort) sshPid=$($t.SshPid)"
                        }
                    } else {
                        if ($t.Ready) {
                            $t.Ready = $false
                            $t.State = 'degraded'
                            Write-TunnelLog 'WARN' "tunnel down localPort=$($t.LocalPort) sshPid=$($t.SshPid) reason=probe-failed"
                        }
                        if ($t.UnreadySince -eq $null) {
                            $t.UnreadySince = $now
                        } elseif (($now - $t.UnreadySince).TotalSeconds -ge $script:UnresponsiveKillSeconds) {
                            Write-TunnelLog 'WARN' "ssh unresponsive localPort=$($t.LocalPort) pid=$($t.SshPid); terminating for restart"
                            try { Stop-Process -Id $t.SshPid -Force -ErrorAction Stop } catch { }
                            $t.ForcedKill = $true
                        }
                    }
                }
            }
        }

        Write-Status -State $state
        Start-Sleep -Milliseconds 1000
    }
}
catch {
    $script:ExitCode = 1
    Write-TunnelLog 'ERROR' "watchdog fatal errorType=$($_.Exception.GetType().Name)"
}
finally {
    try { Write-TunnelLog 'INFO' "watchdog stopping pid=$PID" } catch { }
    foreach ($t in $script:Tunnels) {
        if ($t.Process -ne $null) {
            try {
                $t.Process.Refresh()
                if (-not $t.Process.HasExited) { Stop-Process -Id $t.SshPid -Force -ErrorAction SilentlyContinue }
            } catch { }
        }
        Remove-Item -LiteralPath (Join-Path $script:TunnelDir "ssh-$($t.LocalPort).pid") -Force -ErrorAction SilentlyContinue
        Remove-Item -LiteralPath (Join-Path $script:TunnelDir "ssh-stdout-$($t.LocalPort).tmp") -Force -ErrorAction SilentlyContinue
    }
    try {
        if (Test-Path -LiteralPath $script:WatchdogPidPath) {
            $recorded = (Get-Content -LiteralPath $script:WatchdogPidPath -ErrorAction SilentlyContinue | Select-Object -First 1)
            if ($recorded -and ([int]$recorded -eq $PID)) { Remove-Item -LiteralPath $script:WatchdogPidPath -Force -ErrorAction SilentlyContinue }
        }
    } catch { }
    Remove-Item -LiteralPath $script:StatusPath -Force -ErrorAction SilentlyContinue
    Remove-Item -LiteralPath $script:StopFlagPath -Force -ErrorAction SilentlyContinue
    if ($hasMutex -and $mutex) { try { $mutex.ReleaseMutex() } catch { } }
    if ($mutex) { try { $mutex.Dispose() } catch { } }
}
exit $script:ExitCode
