$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
$envFile = Join-Path $root ".env"
$templateFile = Join-Path $root "configs/debezium/mysql-connector.example.json"
$baseUrl = "http://127.0.0.1:8083"

if (-not (Test-Path $envFile)) { throw ".env not found." }
if (-not (Test-Path $templateFile)) { throw "Connector template not found." }

$vars = @{}
Get-Content $envFile | ForEach-Object {
    if ($_ -match '^([^#=]+)=(.*)$') { $vars[$matches[1].Trim()] = $matches[2].Trim() }
}
foreach ($required in @("MYSQL_CDC_USER", "MYSQL_CDC_PASSWORD")) {
    if (-not $vars[$required]) { throw "$required is missing from .env" }
}

$document = Get-Content -Raw $templateFile | ConvertFrom-Json
$name = $document.name
$document.config.'database.user' = $vars.MYSQL_CDC_USER
$document.config.'database.password' = $vars.MYSQL_CDC_PASSWORD
$configBody = $document.config | ConvertTo-Json -Depth 20
$connectorBody = $document | ConvertTo-Json -Depth 20

try {
    $existing = Invoke-RestMethod -Uri "$baseUrl/connectors/$name/config" -Method Get -TimeoutSec 10
    Invoke-RestMethod -Uri "$baseUrl/connectors/$name/config" -Method Put -ContentType "application/json" -Body $configBody -TimeoutSec 30 | Out-Null
    Write-Host "Updated existing connector: $name" -ForegroundColor Yellow
}
catch {
    $statusCode = $null
    if ($_.Exception.Response) { $statusCode = [int]$_.Exception.Response.StatusCode }
    if ($statusCode -ne 404) { throw }
    Invoke-RestMethod -Uri "$baseUrl/connectors" -Method Post -ContentType "application/json" -Body $connectorBody -TimeoutSec 30 | Out-Null
    Write-Host "Created connector: $name" -ForegroundColor Green
}

Write-Host "Check connector status with scripts/check_debezium_connector.ps1" -ForegroundColor Cyan
