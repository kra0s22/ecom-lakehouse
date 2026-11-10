# scripts/down.ps1 - Stop the environment. Use -v to also delete the data (volumes).
param(
    [switch]$v
)

$ErrorActionPreference = "Stop"
$infra = Resolve-Path (Join-Path $PSScriptRoot "..\infra")

Push-Location $infra
try {
    if ($v) {
        Write-Host "[down] Stopping and DELETING volumes (data will be lost)..." -ForegroundColor Yellow
        docker compose down -v
    }
    else {
        Write-Host "[down] Stopping the stack (data is preserved)..." -ForegroundColor Cyan
        docker compose down
    }
}
finally {
    Pop-Location
}

