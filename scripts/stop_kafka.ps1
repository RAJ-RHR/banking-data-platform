$ErrorActionPreference = 'Stop'
$ProjectRoot = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$PidFile = Join-Path $ProjectRoot 'data\kafka.pid'
if (-not (Test-Path -LiteralPath $PidFile)) { Write-Output 'No project Kafka PID file found.'; exit 0 }
$kafkaPid = [int](Get-Content -LiteralPath $PidFile -Raw).Trim()
$process = Get-Process -Id $kafkaPid -ErrorAction SilentlyContinue
if ($process) {
    Stop-Process -Id $kafkaPid -Force
    Write-Output "Stopped project Kafka process $kafkaPid."
} else {
    Write-Output "Kafka process $kafkaPid was not running."
}
Remove-Item -LiteralPath $PidFile -Force
