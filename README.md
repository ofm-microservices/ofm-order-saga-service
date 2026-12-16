# OFM Order Saga Service

Owns order lifecycle orchestration and saga state; peer services own entities.

## Ownership and flow

Gateway gRPC entry; PostgreSQL saga/outbox; Kafka workflow/CDC; gRPC service clients.

## Technologies and libraries

Go, pgx/sqlx, kafka-go, gRPC, Fx, zap/Prometheus/OTel.

| Library | Role |
|---|---|
| `pgx/v5` and `sqlx` | PostgreSQL driver and SQL convenience layer for the service-owned write model. |
| `google.golang.org/grpc` + protobuf | Typed internal RPC APIs and generated wire contracts. |
| `segmentio/kafka-go` | Kafka consumer/producer integration for event, CDC, or recovery flows. |
| `go.uber.org/zap` / `ofm-common/pkg/logging` | Structured JSON application logs. |
| `prometheus/client_golang` / shared metrics | Counters, histograms and `/metrics` exposition. |
| OpenTelemetry SDK + OTLP | Distributed trace creation/export; HTTP/gRPC instrumentation where the service has those boundaries. |
| `go.uber.org/fx` | Explicit dependency composition and lifecycle wiring. |

## Environment variables

| Variable | Required / default | Purpose |
|---|---|---|
| `APP_ENV` | Optional; default is configured in code | Selects the runtime environment. |
| `APP_LOG_LEVEL` | Optional; default is configured in code | Sets the minimum application log level. |
| `APP_NAME` | Optional; default is configured in code | Sets the service name used in startup and telemetry. |
| `APP_OBSERVABILITY_MODE` | Optional; default is configured in code | Selects production or development transport log detail. |
| `AUTH_SERVICE_ADDRESS` | Optional; default is configured in code | Address of the downstream service gRPC endpoint. |
| `DB_CONN_MAX_LIFETIME` | Optional; default is configured in code | Maximum lifetime for pooled database connections. |
| `DB_HOST` | Optional; default is configured in code | PostgreSQL hostname. |
| `DB_MAX_IDLE_CONNS` | Optional; default is configured in code | Maximum idle database connections. |
| `DB_MAX_OPEN_CONNS` | Optional; default is configured in code | Maximum database connection pool size. |
| `DB_MIGRATIONS_PATH` | Optional; default is configured in code | Migration source path. |
| `DB_MIGRATIONS_TABLE` | Optional; default is configured in code | Schema version tracking table. |
| `DB_NAME` | Optional; default is configured in code | Database name. |
| `DB_PASSWORD` | Optional; default is configured in code | Secret or credential. Supply through a local secret or deployment secret; do not commit real values. |
| `DB_PORT` | Optional; default is configured in code | PostgreSQL port. |
| `DB_SSLMODE` | Optional; default is configured in code | PostgreSQL TLS mode. |
| `DB_USER` | Optional; default is configured in code | Database username. |
| `FILE_SERVICE_ADDRESS` | Required | Address of the downstream service gRPC endpoint. |
| `GIG_SERVICE_ADDRESS` | Required | Address of the downstream service gRPC endpoint. |
| `GIG_SERVICE_ORDER_START_SNAPSHOT_TIMEOUT` | Optional; default is configured in code | Timeout for the named operation. |
| `GRPC_HOST` | Optional; default is configured in code | Internal gRPC listener address. |
| `GRPC_PORT` | Optional; default is configured in code | Internal gRPC listener address. |
| `KAFKA_CHAT_CLOSE_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_CHAT_CREATE_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_CHAT_LIFECYCLE_STREAM` | Optional; default is configured in code | Messaging stream identifier. |
| `KAFKA_COMMAND_BATCH_SIZE` | Optional; default is configured in code | Kafka recovery, consumer, or throughput setting. |
| `KAFKA_COMMAND_MAX_WAIT` | Optional; default is configured in code | Kafka recovery, consumer, or throughput setting. |
| `KAFKA_LEGACY_NATS_PASSWORD` | Optional; unset unless needed | Secret or credential. Supply through a local secret or deployment secret; do not commit real values. |
| `KAFKA_LEGACY_NATS_URL` | Optional; unset unless needed | Kafka recovery, consumer, or throughput setting. |
| `KAFKA_LEGACY_NATS_USER` | Optional; unset unless needed | Kafka recovery, consumer, or throughput setting. |
| `KAFKA_MAIL_SEND_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_ORDER_COMMANDS_STREAM` | Optional; default is configured in code | Messaging stream identifier. |
| `KAFKA_ORDER_COMPLETED_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_ORDER_CONFIRM_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_ORDER_CREATE_RESULT_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_ORDER_CREATE_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_ORDER_DELIVERED_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_ORDER_DISPUTED_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_ORDER_DISPUTE_RESOLVED_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_ORDER_EVENTS_STREAM` | Optional; default is configured in code | Messaging stream identifier. |
| `KAFKA_ORDER_FAIL_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_ORDER_FUNDED_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_ORDER_RELEASE_FAILED_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_ORDER_RELEASE_REQUEST_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_ORDER_REVISION_REQUESTED_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_ORDER_SAGA_DLQ_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_ORDER_SAGA_GROUP_ID` | Optional; default is configured in code | Kafka consumer group or durable identity. |
| `KAFKA_ORDER_SAGA_ORDER_RESULT_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_ORDER_SAGA_PAYMENT_FAILED_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_ORDER_SAGA_PAYMENT_INTENT_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_ORDER_SAGA_PAYMENT_SUCCEEDED_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_ORDER_SAGA_RECOVERY_COMPLETED_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_ORDER_SAGA_RECOVERY_GROUP` | Optional; default is configured in code | Kafka consumer group or durable identity. |
| `KAFKA_ORDER_SAGA_RECOVERY_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_ORDER_SAGA_RELEASE_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_ORDER_SAGA_START_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_PAYMENT_COMMANDS_STREAM` | Optional; default is configured in code | Messaging stream identifier. |
| `KAFKA_PAYMENT_EVENTS_STREAM` | Optional; default is configured in code | Messaging stream identifier. |
| `KAFKA_PAYMENT_INTENT_RESULT_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_PAYMENT_INTENT_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_PAYMENT_ORDER_FAILED_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_PAYMENT_ORDER_SUCCEEDED_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_PAYMENT_RELEASE_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_PAYMENT_WEBHOOK_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_REALTIME_EVENTS_STREAM` | Optional; default is configured in code | Messaging stream identifier. |
| `KAFKA_REALTIME_ORDER_ACCEPTED_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_REALTIME_ORDER_CONFIRMED_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_REALTIME_ORDER_FAILED_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_REALTIME_PAYMENT_READY_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `METRICS_ENABLED` | Optional; default is configured in code | Enables or disables the Prometheus endpoint. |
| `METRICS_HOST` | Optional; default is configured in code | Prometheus listener host. |
| `METRICS_PATH` | Optional; default is configured in code | Prometheus scrape path. |
| `METRICS_PORT` | Optional; default is configured in code | Prometheus listener port. |
| `ORDER_SERVICE_ADDRESS` | Required | Address of the downstream service gRPC endpoint. |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | Optional; default is configured in code | OpenTelemetry exporter endpoint or protocol. |
| `OTEL_EXPORTER_OTLP_PROTOCOL` | Optional; default is configured in code | OpenTelemetry exporter endpoint or protocol. |
| `PAYMENT_SERVICE_ADDRESS` | Required | Address of the downstream service gRPC endpoint. |
| `SERVICE_VERSION` | Optional; default is configured in code | Version attached to telemetry resource attributes. |
| `TRACING_ENABLED` | Optional; default is configured in code | Enables OpenTelemetry trace export. |
| `TRACING_SAMPLE_RATIO` | Optional; default is configured in code | Fraction of traces sampled. |

The table follows the runtime configuration in `config/` (or `internal/config/`). See [`.env.example`](.env.example) for a local template. Never commit real credentials.

## Observability

Services use Uber `zap` structured JSON logs, Prometheus metrics and OpenTelemetry traces. Logs flow through Vector to ClickHouse/Grafana; Prometheus scrapes metrics; OTLP traces flow through the Collector to Tempo/Grafana. See observability configuration in [ofm-infra](https://github.com/ofm-microservices/ofm-infra).

## Tests

`go test ./...` runs Ginkgo/Gomega workflow specs and GoMock service-boundary tests. No Testcontainers dependency is declared.

## Local development

```sh
cp .env.example .env
go test ./...
go run ./cmd/order-saga-service
```

To start the complete local stack, open [ofm-infra](https://github.com/ofm-microservices/ofm-infra) and run `just up`. The service Dockerfile and Helm values are deployment sources.

## Related references

- Shared contracts: [ofm-common](https://github.com/ofm-microservices/ofm-common)
- Local infrastructure: [ofm-infra](https://github.com/ofm-microservices/ofm-infra)
