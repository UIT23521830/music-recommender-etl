param(
    [string]$StateDir,
    [ValidateSet('demographic','interactions')][string]$Mode,
    [ValidateSet('user','user-recording')][string]$ListenScope,
    [ValidateSet('love-or-frequent','listen-threshold')][string]$SelectionRule,
    [switch]$ResumeOnNetwork,
    [int]$RetrySeconds = 300,
    [int]$MaxRestarts = 12,
    [Parameter(ValueFromRemainingArguments = $true)][string[]]$PipelineArgs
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
$modeArgs = @()
if (-not [string]::IsNullOrWhiteSpace($Mode)) { $modeArgs = @('--mode', $Mode) }
if (-not [string]::IsNullOrWhiteSpace($ListenScope)) { $modeArgs += @('--listen-scope', $ListenScope) }
if (-not [string]::IsNullOrWhiteSpace($SelectionRule)) { $modeArgs += @('--selection-rule', $SelectionRule) }
if ($RetrySeconds -lt 1 -or $MaxRestarts -lt 0) { throw 'RetrySeconds must be positive; MaxRestarts must be zero or positive.' }
$pythonExe = Join-Path $scriptDirectory '.venv\Scripts\python.exe'
if (-not (Test-Path -LiteralPath $pythonExe)) { $pythonExe = 'python' }
$restarts = 0
while ($true) {
    & $pythonExe -X utf8 -B (Join-Path $scriptDirectory 'pipeline.py') run --state $StateDir @modeArgs @PipelineArgs
    $resultCode = $LASTEXITCODE
    if ($resultCode -ne 2 -or -not $ResumeOnNetwork) { exit $resultCode }
    if ($MaxRestarts -ne 0 -and $restarts -ge $MaxRestarts) { exit $resultCode }
    $restarts++
    Write-Host "Temporary network/server failure. Resume attempt $restarts after $RetrySeconds seconds. Ctrl+C stops this terminal."
    Start-Sleep -Seconds $RetrySeconds
}
