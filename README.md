# go-kafka

Consumidor Kafka (tópico `save-message`) que persiste mensagens no PostgreSQL.

## Subir infra + app (Docker)

```bash
docker compose up --build
```

## Produzir mensagens de teste

Payload aceito:
- string crua: `hello`
- JSON: `{"content":"hello"}`

Exemplo usando um container temporário com `kcat`:

```bash
docker run --rm -i --network host edenhill/kcat:1.7.1 \
  -b localhost:9092 -t save-message -P
```

Digite linhas e finalize com Ctrl+D.

## Rodar local (sem container do app)

Suba Kafka + Postgres:

```bash
docker compose up -d kafka postgres zookeeper
```

Depois rode o consumidor:

```bash
set KAFKA_BROKERS=localhost:9092
set KAFKA_TOPIC=save-message
set KAFKA_GROUP_ID=go-kafka-consumer
set DB_HOST=localhost
set DB_PORT=5433
set DB_USER=postgres
set DB_PASSWORD=postgres
set DB_NAME=app
set DB_SSLMODE=disable

go run ./cmd/consumer
```
