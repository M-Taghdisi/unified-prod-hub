# MiniTZ canonical temporary worker. Does not alter RDP, system policy or services.
[CmdletBinding()]
param(
    [string]$RootId = $env:MINITZ_COLAB_ROOT_ID,
    [string]$SlotId = $env:MINITZ_COLAB_SLOT_ID,
    [string]$AgentId = $env:MINITZ_COLAB_AGENT_ID,
    [string]$FeedId = $env:MINITZ_COLAB_FEED_ID,
    [ValidateRange(1,1440)][int]$Minutes
)
$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
$receiver = Join-Path $root 'receiver.py'
if (-not (Test-Path -LiteralPath $receiver)) { throw "Canonical receiver not found: $receiver" }
if (-not $RootId) { $RootId = Read-Host 'Existing MiniTZ root ID' }
if (-not $SlotId) { $SlotId = Read-Host 'Existing worker slot ID' }
# Reject WindowsApps app execution aliases: Get-Command finds them even when Python is absent.
$python = Get-Command python.exe -ErrorAction SilentlyContinue
$prefix = @()
if ($python -and $python.Source -like '*\WindowsApps\*') { $python = $null }
if (-not $python) {
    $python = Get-Command py.exe -ErrorAction SilentlyContinue
    if ($python -and $python.Source -like '*\WindowsApps\*') { $python = $null }
    if ($python) { $prefix = @('-3') }
}
if (-not $python) {
    # Reuse an already-installed uv-managed interpreter without network/downloads.
    $uv = Get-Command uv.exe -ErrorAction SilentlyContinue
    if ($uv) {
        $managed = & $uv.Source python find --managed-python --no-python-downloads 3.12 2>$null
        if ($LASTEXITCODE -eq 0 -and $managed -and (Test-Path -LiteralPath $managed)) {
            $python = [pscustomobject]@{ Source = $managed }
        }
    }
}
if (-not $python) { throw 'Python 3 required; no executable Python found (including uv-managed Python).' }
$injected = $false
try {
    if (-not $env:MINITZ_SYNC_TOKEN) {
        $secure = Read-Host 'Registered MiniTZ agent token (hidden)' -AsSecureString
        $ptr = [Runtime.InteropServices.Marshal]::SecureStringToBSTR($secure)
        try { $env:MINITZ_SYNC_TOKEN = [Runtime.InteropServices.Marshal]::PtrToStringBSTR($ptr) }
        finally { [Runtime.InteropServices.Marshal]::ZeroFreeBSTR($ptr) }
        $injected = $true
    }
    $argsList = @('--root', $RootId, '--slot', $SlotId)
    if ($PSBoundParameters.ContainsKey('Minutes')) { $argsList += @('--minutes', [string]$Minutes) }
    if ($AgentId) { $argsList += @('--agent-id', $AgentId) }
    if ($FeedId) { $argsList += @('--feed-id', $FeedId) }
    else { $argsList += '--auto-inbox' }
    & $python.Source @prefix $receiver @argsList
    $code = $LASTEXITCODE
    if ($code -ne 0) { throw "Temporary worker exited with $code; inspect its structured result" }
}
finally {
    if ($injected) { Remove-Item Env:MINITZ_SYNC_TOKEN -ErrorAction SilentlyContinue }
}
