# Go Kafka event lab

This repository contains the comparison source for the Go Kafka course. The lessons build the program step by step; use these files to compare your implementation after completing them.

## Requirements

- Go 1.23.1 or later
- Docker Engine with the Compose plugin
- MySQL 8.0 or later, running locally on port 3306

The Compose file starts one Kafka 3.6.2 KRaft broker with three partitions and replication factor 1. It is a local learning environment, not a fault-tolerant cluster. MySQL is not included in Compose.

## Start the lab

Start Kafka and create the course schema:

```sh
docker compose up -d kafka
docker compose exec kafka /opt/bitnami/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic ticket-events --partitions 3 --replication-factor 1
docker compose exec kafka /opt/bitnami/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic ticket-events.dlq --partitions 3 --replication-factor 1
```

PowerShell can run the same Docker commands. Create only the dedicated course database and tables with a MySQL account that has permission to do so:

```sh
mysql -h 127.0.0.1 -P 3306 -u root -p < schema.sql
```

The SQL creates a separate `go_kafka_lab` database and four course tables. It does not drop or alter existing tables.

Set the credentials for the current terminal session. PowerShell:

```powershell
$env:MYSQL_USER = "root"
$env:MYSQL_PASSWORD = "your-local-password"
```

macOS/Linux:

```sh
export MYSQL_USER=root
export MYSQL_PASSWORD='your-local-password'
```

Build and test:

```sh
go mod tidy
go test -count=1 ./...
go vet ./...
```

Publish a direct event, or create a business row and its outbox event in one MySQL transaction:

```sh
go run . produce -ticket ticket-101 -sequence 1 -status open
go run . create -ticket ticket-102 -status open
```

Run the relay and consumer in separate terminals:

```sh
go run . relay -interval 1s
go run . consume -group ticket-workers-v1
```

Inspect partition assignments and consumer lag:

```sh
docker compose exec kafka /opt/bitnami/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group ticket-workers-v1
```

For local cleanup, `docker compose down` removes the broker container but keeps the named `kafka_data` volume. Add `-v` only when you intend to erase the course broker data.
