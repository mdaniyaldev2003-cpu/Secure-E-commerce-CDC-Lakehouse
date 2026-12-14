$ErrorActionPreference = "Stop"
$name = "ecommerce-mysql-connector"
$status = Invoke-RestMethod -Uri "http://127.0.0.1:8083/connectors/$name/status" -Method Get -TimeoutSec 15
$status | ConvertTo-Json -Depth 10
if ($status.connector.state -ne "RUNNING") {
    Write-Warning "Connector state is $($status.connector.state). Inspect the task trace above and Debezium logs."
}
