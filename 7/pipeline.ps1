$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
$env:PYTHONUTF8 = '1'
$OutputEncoding = [Text.UTF8Encoding]::new($false)
[Console]::OutputEncoding = $OutputEncoding
$py = ".\.venv\Scripts\python.exe"
foreach ($folder in 'logs','results','data') {
    New-Item -ItemType Directory -Force $folder | Out-Null
}
function Invoke-LabStep([string]$ScriptName,[string]$LogFile) {
    & $py -X utf8 -u $ScriptName | Tee-Object -Variable lines
    if ($LASTEXITCODE -ne 0) { throw "Failed: $ScriptName" }
    [IO.File]::WriteAllLines((Join-Path $PWD $LogFile),[string[]]$lines,$OutputEncoding)
}
if (!(Test-Path -LiteralPath "$env:HW6_LAKE/catalog.db")) { throw "Set HW6_LAKE to the restored HW6 directory" }
if ((Invoke-RestMethod 'http://127.0.0.1:18088/health').status -ne 'ok') { throw "Start backend.ps1 first" }
docker compose up -d --wait
if ($LASTEXITCODE -ne 0) { throw "Kafka unavailable" }
Invoke-LabStep setup_topics.py logs/topics.log
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --describe --exclude-internal | Out-File -Encoding utf8 logs/topics.txt
Invoke-LabStep prepare.py logs/selection.json
Invoke-LabStep experiment.py logs/experiment.log
Invoke-LabStep run.py logs/run.jsonl
Invoke-LabStep verify.py logs/verification.log