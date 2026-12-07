<#
 Clean-room check. Builds and starts a throw-away copy of the whole stack, runs the checks inside it, then deletes it.
 It has its own containers (capstone-test-*), volumes, host ports (8090, 3010, 1533), test database (iot_capstone_test)
 and in-memory Parquet storage. The live stack, its databases and the data/ folder are never touched.

 Usage (PowerShell, from anywhere):
   .\scripts\check-clean-build.ps1               # build, check, delete
   .\scripts\check-clean-build.ps1 -NoCache      # rebuild every image from scratch (slow, true clean-room)
   .\scripts\check-clean-build.ps1 -KeepRunning  # leave the test stack running afterwards for manual checks
#>
param([switch]$NoCache, [switch]$KeepRunning)

$ErrorActionPreference = "Continue"
$env:COMPOSE_BAKE = "false"
$env:BUILDX_BAKE_ENTITLEMENTS_FS = "0"
Set-Location (Split-Path $PSScriptRoot -Parent)

$compose = @("compose", "--env-file", ".env.test", "-p", "capstone-test", "-f", "docker-compose.yml", "-f", "docker-compose.test.yml")
$ok = $true

function Step($text) { Write-Host ""; Write-Host "== $text" -ForegroundColor Cyan }

try {
    Step "Removing any old test stack"
    docker @compose down -v --remove-orphans | Out-Null

    Step "Building and starting the test stack (the first time takes several minutes)"
    if ($NoCache) {
        docker @compose build --no-cache
        if ($LASTEXITCODE -ne 0) { throw "build failed" }
    }
    docker @compose up -d --build
    if ($LASTEXITCODE -ne 0) { throw "docker compose up failed" }

    Step "Waiting for the init service (test database and topics)"
    $deadline = (Get-Date).AddMinutes(10)
    $state = ""
    while ((Get-Date) -lt $deadline) {
        $state = (docker inspect -f "{{.State.Status}} {{.State.ExitCode}}" capstone-test-init 2>$null)
        if ($state -like "exited*") { break }
        Start-Sleep -Seconds 5
    }
    if ($state -ne "exited 0") {
        docker logs capstone-test-init
        throw "init did not finish correctly (state: $state)"
    }
    Write-Host "init finished OK"

    Step "Checks inside the dev container (includes the write tests, test database only)"
    docker exec -u vscode -w /workspaces/capstone capstone-test-dev python scripts/smoke_test.py
    if ($LASTEXITCODE -ne 0) { $ok = $false }

    Step "Waiting for Airflow to load the DAG (a few minutes)"
    $found = $false
    $deadline = (Get-Date).AddMinutes(6)
    while ((Get-Date) -lt $deadline) {
        $list = (docker exec capstone-test-airflow airflow dags list 2>$null | Out-String)
        if ($list -match "capstone_healthcheck") { $found = $true; break }
        Start-Sleep -Seconds 10
    }
    if (-not $found) {
        $ok = $false
        Write-Host "Airflow did not list capstone_healthcheck in time" -ForegroundColor Red
    } else {
        Step "Running the Airflow health DAG"
        $out = (docker exec capstone-test-airflow airflow dags test capstone_healthcheck 2>&1 | Out-String)
        ($out -split "`n") | Select-String "\[ OK \]|\[FAIL\]|\[skip\]|DagRun Finished" | ForEach-Object { $_.Line.Trim() }
        if ($out -notmatch "state=success") { $ok = $false }
    }
}
catch {
    $ok = $false
    Write-Host $_ -ForegroundColor Red
}
finally {
    if ($KeepRunning) {
        Write-Host ""
        Write-Host "Test stack left running: Airflow http://localhost:8090  Grafana http://localhost:3010  SQL Server localhost,1533"
        Write-Host "Remove it with: docker compose --env-file .env.test -p capstone-test down -v"
    } else {
        Step "Removing the test stack"
        docker @compose down -v --remove-orphans | Out-Null
    }
}

Write-Host ""
if ($ok) { Write-Host "RESULT: PASSED" -ForegroundColor Green; exit 0 }
else { Write-Host "RESULT: FAILED" -ForegroundColor Red; exit 1 }
