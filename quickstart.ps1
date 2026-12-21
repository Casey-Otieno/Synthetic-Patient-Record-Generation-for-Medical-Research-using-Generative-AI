# Run from PowerShell. No activation or admin privileges required.
$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot
function Invoke-CheckedCommand {
    param([string]$Executable, [string[]]$Arguments)
    & $Executable @Arguments
    if ($LASTEXITCODE -ne 0) { throw "Command failed. Review the output above before continuing." }
}
if (-not (Get-Command uv -ErrorAction SilentlyContinue)) {
    throw "Install uv using winget install --id astral-sh.uv -e and reopen PowerShell."
}
if (-not (Test-Path .\.venv\Scripts\python.exe)) {
    Invoke-CheckedCommand uv @('python','install','3.12')
    Invoke-CheckedCommand uv @('venv','--python','3.12','--seed','.venv')
}
$python = '.\.venv\Scripts\python.exe'
Invoke-CheckedCommand uv @('pip','install','--python',$python,'-r','requirements.txt')
Invoke-CheckedCommand $python @('-m','pytest','-q')
Invoke-CheckedCommand $python @('-m','synthhealth','data')
Invoke-CheckedCommand $python @('-m','synthhealth','eda')
Invoke-CheckedCommand $python @('-m','synthhealth','run')
Invoke-CheckedCommand $python @('-m','synthhealth','generate','--count','100')
Write-Host 'Ready. Launch the dashboard with .\.venv\Scripts\python.exe -m streamlit run dashboard.py --server.address 127.0.0.1'
