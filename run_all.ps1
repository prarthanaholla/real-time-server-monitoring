# Starts the pipeline from scratch, replays the dataset and checks the results.
# This deletes the pipeline's previous database contents. Docker Desktop must be running.
param([double]$Speed = 30)  # replay speed; 1 is real time (2 hours)

Set-Location $PSScriptRoot
$env:REPLAY_SPEED = $Speed.ToString([Globalization.CultureInfo]::InvariantCulture)

docker ps | Out-Null
if ($LASTEXITCODE -ne 0) { Write-Host "Docker is not running. Open Docker Desktop and try again."; exit 1 }

Write-Host "Clearing the previous run..."
docker compose --progress quiet down --volumes --remove-orphans
Write-Host "Building the image (the first time takes several minutes)..."
docker compose --progress quiet build
if ($LASTEXITCODE -ne 0) { Write-Host "Building the image failed. See the messages above."; exit 1 }
Write-Host "Starting Kafka, PostgreSQL, Spark and Grafana (about 30 seconds)..."
docker compose --progress quiet up --detach
if ($LASTEXITCODE -ne 0) { Write-Host "Starting failed. Run 'docker compose logs' to see why."; exit 1 }

$port = if ($env:GRAFANA_PORT) { $env:GRAFANA_PORT } else { 3000 }
$dashboard = "http://localhost:$port/d/server-monitoring"
Write-Host "Open the live dashboard: $dashboard"
docker compose logs --follow --no-log-prefix producer
Write-Host "Checking the results..."
docker compose --progress quiet run --rm --no-deps producer python -m monitoring_pipeline.verify
if ($LASTEXITCODE -ne 0) { Write-Host "Run 'docker compose logs' to see what went wrong."; exit 1 }
Write-Host "Dashboard: $dashboard"
Write-Host "The pipeline is still running. Stop it with: docker compose stop"
