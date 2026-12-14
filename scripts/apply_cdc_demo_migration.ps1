$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
$envFile = Join-Path $root ".env"
$sqlFile = Join-Path $root "docker/mysql/init/02-create-cdc-demo-table.sql"

if (-not (Test-Path $envFile)) { throw ".env not found. Create it from .env.example first." }
if (-not (Test-Path $sqlFile)) { throw "Migration SQL not found: $sqlFile" }

$vars = @{}
Get-Content $envFile | ForEach-Object {
    if ($_ -match '^([^#=]+)=(.*)$') { $vars[$matches[1].Trim()] = $matches[2].Trim() }
}
if (-not $vars.MYSQL_ROOT_PASSWORD) { throw "MYSQL_ROOT_PASSWORD is missing from .env" }

Get-Content -Raw $sqlFile | docker compose -f (Join-Path $root "docker-compose.yml") exec -T -e "MYSQL_PWD=$($vars.MYSQL_ROOT_PASSWORD)" mysql mysql -uroot
if ($LASTEXITCODE -ne 0) { throw "CDC demo migration failed (exit code $LASTEXITCODE)." }
Write-Host "CDC demo table migration applied." -ForegroundColor Green
