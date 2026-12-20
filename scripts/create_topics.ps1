# Creates all Kafka topics required by the Real-Time Payment Intelligence Platform.
$ErrorActionPreference = "Stop"
$BootstrapServer = if ($env:KAFKA_INTERNAL_BOOTSTRAP) { $env:KAFKA_INTERNAL_BOOTSTRAP } else { "kafka:29092" }

function New-KafkaTopic {
    param(
        [Parameter(Mandatory = $true)][string]$Topic,
        [Parameter(Mandatory = $true)][int]$Partitions
    )
    docker compose exec kafka kafka-topics `
        --bootstrap-server $BootstrapServer `
        --create `
        --if-not-exists `
        --topic $Topic `
        --partitions $Partitions `
        --replication-factor 1
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to create topic: $Topic"
    }
}

New-KafkaTopic "transactions.raw" 6
New-KafkaTopic "transactions.valid" 6
New-KafkaTopic "transactions.deduped" 6
New-KafkaTopic "transactions.enriched" 6
New-KafkaTopic "transactions.dlq" 3
New-KafkaTopic "transactions.late" 3

New-KafkaTopic "customers" 3
New-KafkaTopic "merchants" 3

New-KafkaTopic "customer.metrics.5m" 6
New-KafkaTopic "customer.metrics.1h" 6
New-KafkaTopic "customer.metrics.24h" 6
New-KafkaTopic "merchant.metrics.5m" 6

New-KafkaTopic "connect.dlq" 3

Write-Host "All Kafka topics created."
