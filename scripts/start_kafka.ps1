$ErrorActionPreference = 'Stop'
$ProjectRoot = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$Java = Join-Path $ProjectRoot '.tools\java\bin\java.exe'
$KafkaLibs = Join-Path $ProjectRoot '.tools\kafka\libs\*'
$Config = Join-Path $ProjectRoot 'config\kafka-server.properties'
$DataRoot = Join-Path $ProjectRoot 'data'
$LogRoot = Join-Path $ProjectRoot 'logs'
$KafkaMeta = Join-Path $DataRoot 'kafka-logs\meta.properties'
$PidFile = Join-Path $DataRoot 'kafka.pid'
$Stdout = Join-Path $LogRoot 'kafka.stdout.log'
$Stderr = Join-Path $LogRoot 'kafka.stderr.log'

if (-not (Test-Path -LiteralPath $Java)) { throw "Portable Java not found at $Java. Run the setup instructions first." }
if (-not (Test-Path -LiteralPath (Join-Path $ProjectRoot '.tools\kafka\libs'))) { throw 'Portable Kafka not found under .tools\kafka.' }
New-Item -ItemType Directory -Force -Path (Join-Path $DataRoot 'kafka-logs'),$LogRoot | Out-Null

if (-not (Test-Path -LiteralPath $KafkaMeta)) {
    $clusterId = (& $Java -cp $KafkaLibs kafka.tools.StorageTool random-uuid).Trim()
    & $Java -cp $KafkaLibs kafka.tools.StorageTool format --standalone -t $clusterId -c $Config
    if ($LASTEXITCODE -ne 0) { throw 'Kafka storage formatting failed.' }
}

$existing = Get-Process -ErrorAction SilentlyContinue | Where-Object { $_.Path -eq $Java }
if ($existing) {
    Write-Output "Kafka Java process already running: $($existing.Id -join ', ')"
    exit 0
}

$LogProperty = '-Dkafka.logs.dir=' + (Join-Path $ProjectRoot 'logs')
$argumentLine = "-Xms256m -Xmx512m `"$LogProperty`" -cp `"$KafkaLibs`" kafka.Kafka `"$Config`""
$process = Start-Process -FilePath $Java -ArgumentList $argumentLine -WorkingDirectory $ProjectRoot -WindowStyle Hidden -RedirectStandardOutput $Stdout -RedirectStandardError $Stderr -PassThru
Set-Content -LiteralPath $PidFile -Value $process.Id -Encoding ascii
Write-Output "Started local Kafka KRaft broker PID $($process.Id) on 127.0.0.1:9092"
