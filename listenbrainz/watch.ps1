param(
    [string]$StateDir,
    [ValidateSet('demographic','interactions')][string]$Mode,
    [ValidateSet('user','user-recording')][string]$ListenScope,
    [ValidateSet('love-or-frequent','listen-threshold')][string]$SelectionRule,
    [int]$IntervalSeconds = 180
)
$ErrorActionPreference = 'Stop'
$scriptDirectory = $PSScriptRoot
if ([string]::IsNullOrWhiteSpace($scriptDirectory)) {
    $scriptFile = $PSCommandPath
    if ([string]::IsNullOrWhiteSpace($scriptFile)) { $scriptFile = $MyInvocation.MyCommand.Path }
    if ([string]::IsNullOrWhiteSpace($scriptFile)) { throw 'Cannot locate this script. Launch it with powershell -File and the script path.' }
    $scriptDirectory = [System.IO.Path]::GetDirectoryName($scriptFile)
}
if ([string]::IsNullOrWhiteSpace($StateDir)) {
    $stateFolder = if ($Mode -eq 'interactions' -and $ListenScope -ne 'user' -and $SelectionRule -ne 'listen-threshold') { 'state-preferences' } elseif ($Mode -eq 'interactions' -and $ListenScope -ne 'user') { 'state-interactions-pairs' } elseif ($Mode -eq 'interactions') { 'state-interactions' } else { 'state' }
    $StateDir = Join-Path $scriptDirectory $stateFolder
}
if ($IntervalSeconds -lt 1) { throw 'IntervalSeconds must be positive.' }
$progressPath = Join-Path $StateDir 'progress.json'
while ($true) {
    try {
        $p = Get-Content -LiteralPath $progressPath -Raw -ErrorAction Stop | ConvertFrom-Json -ErrorAction Stop
        $updated = [datetimeoffset]::Parse($p.updated_at_utc).ToOffset([timespan]::FromHours(7))
        $scanPercent = 0.0
        if ($null -ne $p.scan_percent) { $scanPercent = [double]$p.scan_percent }
        $qualifiedCount = 'pending'
        if ($null -ne $p.users_qualified) { $qualifiedCount = $p.users_qualified }
        $stateGiB = [double]$p.state_bytes / 1GB
        $freeGiB = [double]$p.disk_free_bytes / 1GB
        '{0:dd/MM HH:mm:ss} VN | {1} | phase={2} | scan={3:N2}% | profiles={4}/{5} | eligible={6} | listens={7} | recordings={8}/{9} | artists={10}/{11} | qualified={12} | state={13:N3} GiB | free={14:N2} GiB' -f `
            $updated, $p.status, $p.phase, $scanPercent, $p.users_checked, $p.users_discovered, `
            $p.users_profile_eligible, $p.listens_stored, $p.recordings_checked, $p.recordings_total, `
            $p.artists_checked, $p.artists_total, $qualifiedCount, $stateGiB, $freeGiB
        if ($p.feedback_user -eq $p.current_user -and $p.feedback_items_total -gt 0) {
            Write-Host ('Feedback: {0}/{1} items; page checkpoint saved.' -f $p.feedback_items_read, $p.feedback_items_total)
        }
        if ($p.last_error) { Write-Warning $p.last_error }
        if ($p.status -eq 'running' -and $p.pid) {
            $activeProcess = Get-Process -Id ([int]$p.pid) -ErrorAction SilentlyContinue
            if ($null -eq $activeProcess) { Write-Warning ('Process {0} is no longer active. Run the same command to resume the checkpoint.' -f $p.pid) }
        }
        $heartbeatAge = ([datetimeoffset]::UtcNow - [datetimeoffset]::Parse($p.updated_at_utc)).TotalSeconds
        if ($p.status -eq 'running' -and $heartbeatAge -gt 120) { Write-Warning ('No fresh heartbeat for {0:N0}s; check the run terminal.' -f $heartbeatAge) }
        if ($p.wait_reason) { Write-Host ('Waiting: {0}; server requested {1}s.' -f $p.wait_reason, $p.wait_seconds) }
        if ($p.status -eq 'complete') {
            Write-Host ('Completed. Manifest: {0}' -f $p.published_manifest)
            break
        }
    } catch {
        Write-Warning ('Progress not readable yet: {0}' -f $_.Exception.Message)
    }
    Start-Sleep -Seconds $IntervalSeconds
}
