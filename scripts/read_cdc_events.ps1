param(
    [string]$Topic = "ecommerce.ecommerce.cdc_demo_events",
    [int]$MaxMessages = 3
)

if ($MaxMessages -lt 1) { throw "MaxMessages must be >= 1" }

docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh `
    --bootstrap-server kafka:19092 `
    --topic $Topic `
    --from-beginning `
    --max-messages $MaxMessages
