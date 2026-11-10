# scripts/up.ps1 - Start the local lakehouse environment (idempotent).
$ErrorActionPreference = "Stop"
$infra = Resolve-Path (Join-Path $PSScriptRoot "..\infra")

Push-Location $infra
try {
    if (-not (Test-Path ".env")) {
        Copy-Item ".env.example" ".env"
        Write-Host "[up] Created infra/.env from .env.example (review the credentials if you want)." -ForegroundColor Yellow
    }
    Write-Host "[up] Levantando stack..." -ForegroundColor Cyan
    docker compose up -d
    Write-Host "[up] Status:" -ForegroundColor Cyan
    docker compose ps
    Write-Host "[up] Endpoints -> S3: http://localhost:7070   Postgres: 127.0.0.1:5432" -ForegroundColor Green
}
finally {
    Pop-Location
}

