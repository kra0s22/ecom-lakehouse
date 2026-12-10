# scripts/up.ps1 - Start the local lakehouse environment (idempotent).
$ErrorActionPreference = "Stop"
$infra = Resolve-Path (Join-Path $PSScriptRoot "..\infra")

Push-Location $infra
try {
    if (-not (Test-Path ".env")) {
        Copy-Item ".env.example" ".env"
        Write-Host "[up] Created infra/.env from .env.example (review the credentials if you want)." -ForegroundColor Yellow
    }
    Write-Host "[up] Starting stack (postgres, s3, spark)..." -ForegroundColor Cyan
    docker compose up -d postgres s3 spark

    Write-Host "[up] Waiting for Postgres to be healthy..." -ForegroundColor Cyan
    $ok = $false
    for ($i = 0; $i -lt 30; $i++) {
        $h = docker inspect -f "{{.State.Health.Status}}" postgres 2>$null
        if ($h -eq "healthy") { $ok = $true; break }
        Start-Sleep -Seconds 2
    }
    if (-not $ok) { Write-Host "[up] Warning: Postgres did not reach 'healthy' in time." -ForegroundColor Red }

    # Airflow metadata DB (needed because the Postgres init only runs on a fresh volume).
    $db = docker exec postgres psql -U ecom -d ecom -tAc "SELECT 1 FROM pg_database WHERE datname='airflow'" 2>$null
    if ($db -ne "1") {
        docker exec postgres psql -U ecom -d ecom -c "CREATE DATABASE airflow;" | Out-Null
        Write-Host "[up] Created metadata database 'airflow'." -ForegroundColor Yellow
    }

    Write-Host "[up] Build + start Airflow and the dashboard (slow the 1st time)..." -ForegroundColor Cyan
    docker compose up -d --build airflow
    docker compose up -d dashboard

    Write-Host "[up] Status:" -ForegroundColor Cyan
    docker compose ps
    Write-Host "[up] Endpoints -> S3: http://localhost:7070   Postgres: 127.0.0.1:5432   Airflow: http://localhost:8080 (admin/admin)   Dashboard: http://localhost:8501" -ForegroundColor Green
}
finally {
    Pop-Location
}

