# One-window launcher for Windows: Kafka + topics + detector + fake traffic + live alerts.
# Run from the project folder (where pom.xml is):
#   powershell -ExecutionPolicy Bypass -File .\run.ps1
# Ctrl+C stops everything.

$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot
New-Item -ItemType Directory -Force -Path logs | Out-Null

# ---------- 1. Java 17 ----------
if (-not (Get-Command java -ErrorAction SilentlyContinue)) {
    Write-Host "Java not found. Installing JDK 17 via winget..."
    winget install --id Microsoft.OpenJDK.17 -e --accept-source-agreements --accept-package-agreements
    Write-Host "JDK installed. CLOSE this window, open a NEW PowerShell, and run the script again."
    exit 0
}

# ---------- 2. Maven (downloaded locally if missing) ----------
$mvn = (Get-Command mvn.cmd -ErrorAction SilentlyContinue).Source
if (-not $mvn) {
    $mvnHome = "C:\tools\apache-maven-3.9.9"
    if (-not (Test-Path $mvnHome)) {
        Write-Host "Downloading Maven..."
        New-Item -ItemType Directory -Force -Path C:\tools | Out-Null
        Invoke-WebRequest "https://archive.apache.org/dist/maven/maven-3/3.9.9/binaries/apache-maven-3.9.9-bin.zip" -OutFile C:\tools\maven.zip
        Expand-Archive C:\tools\maven.zip -DestinationPath C:\tools -Force
    }
    $mvn = "$mvnHome\bin\mvn.cmd"
}

# ---------- 3. Kafka 3.9.1 (last line with Windows .bat scripts) ----------
$kafka = "C:\kafka"
if (-not (Test-Path "$kafka\bin\windows\kafka-run-class.bat")) {
    Write-Host "Downloading Kafka..."
    Invoke-WebRequest "https://archive.apache.org/dist/kafka/3.9.1/kafka_2.13-3.9.1.tgz" -OutFile C:\kafka.tgz
    New-Item -ItemType Directory -Force -Path $kafka | Out-Null
    tar -xzf C:\kafka.tgz -C $kafka --strip-components=1
}
$bin  = "$kafka\bin\windows"
$boot = "localhost:9092"

# KRaft config with Windows-friendly data dir
$cfg = "$kafka\config\kraft\server-win.properties"
(Get-Content "$kafka\config\kraft\server.properties") `
    -replace '^log.dirs=.*', 'log.dirs=C:/kafka-data' | Set-Content $cfg

$procs = @()
function Stop-All {
    Write-Host "`nStopping..."
    foreach ($p in $procs) { if ($p -and -not $p.HasExited) { taskkill /PID $p.Id /T /F *> $null } }
}

try {
    # ---------- 4. start Kafka ----------
    if (-not (Test-Path "C:\kafka-data\meta.properties")) {
        $id = (& "$bin\kafka-run-class.bat" kafka.tools.StorageTool random-uuid | Select-Object -Last 1).Trim()
        & "$bin\kafka-run-class.bat" kafka.tools.StorageTool format -t $id -c $cfg | Out-Null
    }
    $procs += Start-Process cmd -ArgumentList "/c `"$bin\kafka-server-start.bat`" `"$cfg`"" `
        -WindowStyle Hidden -PassThru -RedirectStandardOutput logs\kafka.log -RedirectStandardError logs\kafka.err

    Write-Host -NoNewline "Waiting for Kafka"
    $up = $false
    for ($i = 0; $i -lt 60; $i++) {
        & "$bin\kafka-topics.bat" --bootstrap-server $boot --list *> $null
        if ($LASTEXITCODE -eq 0) { $up = $true; break }
        Write-Host -NoNewline "."; Start-Sleep 1
    }
    Write-Host ""
    if (-not $up) { throw "Kafka did not start. See logs\kafka.log and logs\kafka.err" }

    # ---------- 5. topics ----------
    foreach ($t in "transactions", "fraud-alerts") {
        & "$bin\kafka-topics.bat" --bootstrap-server $boot --create --if-not-exists --topic $t --partitions 3 --replication-factor 1 | Out-Null
    }

    # ---------- 6. build ----------
    & $mvn -q -B compile
    if ($LASTEXITCODE -ne 0) { throw "Build failed (see error above)" }

    function Start-App($name) {
        Start-Process $mvn -ArgumentList "-q -B exec:java `"-Dexec.mainClass=fraud.$name`"" `
            -WindowStyle Hidden -PassThru -RedirectStandardOutput "logs\$name.log" -RedirectStandardError "logs\$name.err"
    }
    $procs += Start-App "FraudDetectorApp"
    Start-Sleep 8
    $procs += Start-App "TransactionProducer"

    Write-Host "Running. Fraud alerts below (Ctrl+C to stop):"
    Write-Host "-------------------------------------------------"
    & $mvn -q -B exec:java "-Dexec.mainClass=fraud.AlertConsumer"
}
finally {
    Stop-All
}
