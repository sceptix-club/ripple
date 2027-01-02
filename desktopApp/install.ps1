# Run elevated on the Windows trial PC, from an administrator-controlled directory.
#Requires -RunAsAdministrator
param(
    [Parameter(Mandatory)][string]$Ollama,
    [string]$Config = 'local.toml'
)
$ErrorActionPreference = 'Stop'
$python = (Resolve-Path "$PSScriptRoot/.venv/Scripts/python.exe").Path
$ollamaPath = (Resolve-Path $Ollama).Path
$configPath = (Resolve-Path "$PSScriptRoot/$Config").Path
$settings = New-ScheduledTaskSettingsSet -RestartCount 999 -RestartInterval (New-TimeSpan -Minutes 1) -ExecutionTimeLimit ([TimeSpan]::Zero) -StartWhenAvailable
$trigger = New-ScheduledTaskTrigger -AtStartup
$principal = New-ScheduledTaskPrincipal -UserId 'NT AUTHORITY\LOCAL SERVICE' -LogonType ServiceAccount
$state = Join-Path $env:ProgramData 'RippleTrial'
New-Item -ItemType Directory -Force $state | Out-Null
icacls $state /inheritance:r /grant:r '*S-1-5-19:(OI)(CI)M' '*S-1-5-32-544:(OI)(CI)F' '*S-1-5-18:(OI)(CI)F'
if ($LASTEXITCODE) { throw 'State directory permissions failed' }
Push-Location $PSScriptRoot
try {
    & $python -m ripple --config $configPath --state $state --provision
    if ($LASTEXITCODE) { throw 'Provide the trial keys and check the desktop configuration before installing.' }
    & $python -m ripple --config $configPath --state $state --check
    if ($LASTEXITCODE) { throw 'Desktop preflight failed.' }
} finally { Pop-Location }
function Register-RippleTask($name, $exe, $arguments) {
    $action = New-ScheduledTaskAction -Execute $exe -Argument $arguments -WorkingDirectory $PSScriptRoot
    Register-ScheduledTask -TaskName $name -Action $action -Principal $principal -Trigger $trigger -Settings $settings -Force
}
Register-RippleTask 'Ripple Ollama' $ollamaPath 'serve'
Register-RippleTask 'Ripple Desktop Trial' $python "-m ripple --trial --config `"$configPath`" --state `"$state`""
powercfg /change standby-timeout-ac 0
if ($LASTEXITCODE) { throw 'Could not disable AC sleep' }
Set-Service bthserv -StartupType Automatic
Start-Service bthserv
Write-Host 'Turn Bluetooth on in Windows Settings and verify the radio after reboot.'
