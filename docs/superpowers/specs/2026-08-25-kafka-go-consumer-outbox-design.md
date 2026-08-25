# Go and Reactive Kafka Consumer Outbox Performance Design

## Goal

Build equivalent Go and Kotlin HTTP-to-Kafka producers and MySQL-persisting consumers, including transactional `db.message` result publication and independent `outbox-events` publishers, so their end-to-end asynchronous processing performance can be compared under the same delivery guarantees.

## Scope

### Included

- A Go HTTP producer and consumer in `/Users/macbong/workspace/kafka-go`
- The same `POST /api/v1/messages` contract in Go and Kotlin
- A shared JSON event envelope containing a stable `eventId`
- Spring Boot downgrade from 4.1.0 to 3.5.16
- Jackson 3 to Jackson 2 migration required by Spring Boot 3.5
- Reactor Kafka and Confluent Go input consumers
- R2DBC MySQL persistence in Kotlin and `database/sql` MySQL persistence in Go
- Atomic insertion of original message and outbox record
- Unique constraints on source data and outbox source event IDs
- Kafka-transactional publication to `db.message` together with input offset commit
- Independent polling Outbox Publisher to `outbox-events`
- Database migrations
- Korean comments for non-obvious transaction and idempotency decisions
- Unit, integration, transaction, and compatibility tests
- A repeatable end-to-end benchmark that measures HTTP-to-`db.message` processing
- Korean README updates in both projects

### Excluded

- Avro and Schema Registry
- XA or other distributed transaction coordinators
- A downstream consumer for `db.message` or `outbox-events`
- Authentication, authorization, and deployment automation
- Initializing Git or creating branches/remotes in `kafka-go`

## Delivery Guarantees

MySQL and Kafka cannot participate in one native atomic transaction. The design therefore composes two guarantees:

1. Original message and outbox intent are atomic in one MySQL transaction.
2. `db.message` publication and the consumed input offset are atomic in one Kafka transaction.

If MySQL fails, both database writes roll back and the Kafka transaction aborts, so the input offset is not committed. If MySQL commits and the Kafka transaction later fails, Kafka redelivers the input. Unique constraints make the repeated database operation idempotent, after which the result event and offset can be committed again.

This produces effectively-once MySQL storage and Kafka exactly-once consume-transform-produce behavior for consumers configured with `isolation.level=read_committed`.

The Outbox Publisher has an unavoidable acknowledgement/status-update gap. It may publish the same outbox event again after a crash, so downstream consumers must deduplicate by `eventId`.

## Shared Event Contracts

### Input: `MessageEvent`

Topic default: `reactive-messages`

```json
{
  "eventId": "b53647ea-8ed2-4d83-a72a-314bb8851f37",
  "key": "customer-1",
  "payload": "hello kafka",
  "occurredAt": "2026-08-25T00:00:00Z"
}
```

All fields are required. `eventId` must be a UUID, `key` and `payload` must be non-blank strings, and `occurredAt` must be an ISO-8601 UTC instant.

### Result: `MessagePersistedEvent`

Topic default: `db.message`

```json
{
  "eventId": "5ef93d09-a8df-4ff6-994d-81b77d8e781e",
  "sourceEventId": "b53647ea-8ed2-4d83-a72a-314bb8851f37",
  "messageId": "98784f43-3758-48bd-84e4-88b97239c882",
  "key": "customer-1",
  "payload": "hello kafka",
  "savedAt": "2026-08-25T00:00:01Z"
}
```

`eventId` identifies the result event. `sourceEventId` links it to the consumed input.

### Outbox: `OutboxEvent`

Topic default: `outbox-events`

```json
{
  "eventId": "a42ac099-30fe-4781-b38c-a8442f9f18ca",
  "sourceEventId": "b53647ea-8ed2-4d83-a72a-314bb8851f37",
  "eventType": "MESSAGE_SAVED",
  "aggregateType": "MESSAGE",
  "aggregateId": "98784f43-3758-48bd-84e4-88b97239c882",
  "payload": "{...}",
  "occurredAt": "2026-08-25T00:00:01Z"
}
```

## Go Application

### Package Structure

```text
kafka-go
├── cmd/server/main.go
├── internal/domain/message.go
├── internal/application
│   ├── producer_service.go
│   ├── persist_service.go
│   └── outbox_service.go
├── internal/adapter/http
│   ├── handler.go
│   └── response.go
├── internal/adapter/kafka
│   ├── producer.go
│   ├── consumer.go
│   ├── transactional_result_publisher.go
│   └── outbox_publisher.go
├── internal/adapter/mysql
│   ├── message_repository.go
│   ├── outbox_repository.go
│   └── transaction.go
├── internal/config/config.go
├── migrations/001_create_message_and_outbox.sql
├── go.mod
└── README.md
```

### Behavior

- Use the standard `net/http` router.
- Use `github.com/confluentinc/confluent-kafka-go/v2/kafka` for Kafka production, consumption, and transactions.
- Confluent Go is selected because its high-level API supports `BeginTransaction`, `SendOffsetsToTransaction`, and `CommitTransaction`, allowing result publication and consumed offsets to share one Kafka transaction.
- The client wraps native `librdkafka` through CGO. README benchmark interpretation and a concise Korean configuration comment must state that measured Go results include `librdkafka` behavior and are not a pure comparison of Go code against the JVM.
- Generate the UUID and UTC timestamp in the application service.
- Serialize `MessageEvent` as JSON.
- Set the Kafka record key to the request key.
- Configure required acknowledgements for all replicas and idempotent-safe synchronous publication behavior supported by the library.
- Return `201 Created` only after the Confluent delivery report confirms broker acknowledgement.
- Return the same success fields as Kotlin: `eventId`, `topic`, `partition`, and `offset`. Correlate each request with its delivery report and never fabricate metadata when delivery fails or is missing.
- Return a stable common JSON error envelope.
- Use dependency injection around a publisher interface so HTTP and application behavior are tested without Kafka.

### Go Consumer Flow

1. Disable automatic offset commits and consume only `read_committed` records from `reactive-messages`.
2. Validate and deserialize `MessageEvent`.
3. In one MySQL transaction, insert the message and its outbox row.
4. Treat a verified unique-key replay as an already-persisted success.
5. After the MySQL commit, begin a Kafka transaction and publish `MessagePersistedEvent` to `db.message`.
6. Pass the next consumed offset and current consumer-group metadata to `SendOffsetsToTransaction`.
7. Call `CommitTransaction`; on a Kafka error requiring abort, call `AbortTransaction` and allow the input to be redelivered.

The Go application also runs an independent polling Outbox Publisher with the same states, retry limit, ordering, and at-least-once duplicate window as the Kotlin application.

## Kotlin Producer Changes

- Downgrade to Spring Boot 3.5.16.
- Use Boot 3.5-managed Jackson 2 modules and `com.fasterxml.jackson` imports.
- Replace the current raw string Kafka value with serialized `MessageEvent` JSON.
- Include `eventId`, `key`, `payload`, and `occurredAt` in the Kafka value.
- Keep `acks=all`, producer idempotence, safe error responses, and the real embedded-broker compatibility test.
- Update runtime compatibility documentation and dependency assertions for the selected Boot 3.5 graph.

## Kotlin Consumer Flow

### Components

```text
adapter/input/kafka
└── ReactiveMessageConsumer

application/port/input
└── PersistConsumedMessageUseCase

application/port/output
├── MessageStore
├── OutboxStore
└── PersistedEventPublisher

application/service
└── PersistConsumedMessageService

adapter/output/r2dbc
├── R2dbcMessageStore
├── R2dbcOutboxStore
└── R2dbcConsumedMessageTransaction

adapter/output/kafka
└── TransactionalPersistedEventPublisher
```

### Processing Sequence

1. `ReactiveMessageConsumer` receives an input batch using Reactor Kafka transactional receive semantics.
2. It validates and deserializes `MessageEvent`.
3. A single `TransactionalOperator` inserts the message and outbox record.
4. A duplicate `source_event_id` is loaded as an already processed success rather than treated as a fatal error.
5. After the database transaction completes, the consumer creates `MessagePersistedEvent`.
6. It publishes the result to `db.message` within the current Kafka transaction.
7. It commits the Kafka transaction, which atomically makes the output visible and commits the input offset.
8. Any database or result-publication error aborts the Kafka transaction and leaves the input offset uncommitted.

Kafka consumers of transactional outputs must use `isolation.level=read_committed`.

## Database Schema

### `messages`

```sql
CREATE TABLE messages (
    id CHAR(36) NOT NULL,
    event_id CHAR(36) NOT NULL,
    message_key VARCHAR(255) NOT NULL,
    payload TEXT NOT NULL,
    occurred_at TIMESTAMP(6) NOT NULL,
    saved_at TIMESTAMP(6) NOT NULL,
    PRIMARY KEY (id),
    UNIQUE KEY uk_messages_event_id (event_id)
);
```

### `outbox_events`

```sql
CREATE TABLE outbox_events (
    id CHAR(36) NOT NULL,
    event_id CHAR(36) NOT NULL,
    source_event_id CHAR(36) NOT NULL,
    event_type VARCHAR(100) NOT NULL,
    aggregate_type VARCHAR(100) NOT NULL,
    aggregate_id CHAR(36) NOT NULL,
    payload JSON NOT NULL,
    status VARCHAR(20) NOT NULL,
    retry_count INT NOT NULL DEFAULT 0,
    occurred_at TIMESTAMP(6) NOT NULL,
    published_at TIMESTAMP(6) NULL,
    last_error VARCHAR(1000) NULL,
    PRIMARY KEY (id),
    UNIQUE KEY uk_outbox_event_id (event_id),
    UNIQUE KEY uk_outbox_source_event_id (source_event_id),
    KEY idx_outbox_status_occurred (status, occurred_at)
);
```

Flyway runs versioned schema migrations through the MySQL JDBC driver at startup. Runtime data access remains R2DBC.

## Outbox Publisher

### Processing

1. Poll a bounded batch of `PENDING` rows ordered by `occurred_at`.
2. Claim rows to prevent concurrent application instances from publishing the same row simultaneously. Use an atomic status transition from `PENDING` to `PROCESSING` with lease timestamps or MySQL locking appropriate for R2DBC.
3. Publish each `OutboxEvent` JSON to `outbox-events` using its `eventId` as the Kafka key.
4. After broker acknowledgement, update the row to `PUBLISHED` and set `published_at`.
5. On failure, increment `retry_count`, retain a sanitized `last_error`, and return the row to `PENDING` until the configured retry limit.
6. Rows that exceed the retry limit transition to `FAILED` for operator intervention.

Both Go and Kotlin relays are at-least-once. Downstream deduplication by event ID is required.

## Configuration

Defaults:

```text
KAFKA_INPUT_TOPIC=reactive-messages
KAFKA_PERSISTED_TOPIC=db.message
KAFKA_OUTBOX_TOPIC=outbox-events
KAFKA_CONSUMER_GROUP=reactive-kafka-mysql-writer
KAFKA_TRANSACTIONAL_ID_PREFIX=reactive-kafka-persist-
OUTBOX_POLL_INTERVAL=1s
OUTBOX_BATCH_SIZE=100
OUTBOX_MAX_RETRIES=10
```

Kafka transactional IDs must be unique per running instance. Each implementation has a distinct consumer group and transactional-ID prefix during isolated benchmark runs, and an instance identifier is appended to the configured prefix.

## Error Handling

- Invalid input events are not retried indefinitely. They are routed to a configurable dead-letter topic after recording a safe reason, or the consumer is stopped if DLT is explicitly disabled.
- Transient MySQL and Kafka failures abort processing and retry with bounded exponential backoff.
- Duplicate-key errors for the two unique source IDs are treated as idempotent replay only after loading and verifying the existing records match the source event.
- Logs contain source event ID, topic, partition, and offset but never payloads or credentials.
- HTTP responses keep the existing common error contract.

Default dead-letter topic: `reactive-messages.DLT`.

## Korean Comments

Comments are required where the reason is not obvious from the code:

- why a duplicate constraint violation is treated as success;
- why the database transaction finishes before the Kafka transaction commits;
- why `db.message` and the input offset share one Kafka transaction;
- why the Outbox Publisher can still deliver duplicates;
- why downstream consumers need `read_committed` and event-ID deduplication.

Comments must not restate simple syntax or annotate every line.

## Testing

### Go

- Application service event generation and validation
- HTTP success/error contracts with `httptest`
- Kafka producer mapping and delivery-report correlation through an injected abstraction
- MySQL Testcontainers integration for atomic message and outbox inserts
- Rollback and verified duplicate replay tests
- Kafka transaction integration proving `db.message` and the consumed offset commit or abort together
- Outbox success, retry, and duplicate-window tests
- Configuration validation
- `go test ./...`, `go vet ./...`, and `go build ./...`

### Kotlin

- Boot 3.5 context and dependency compatibility
- Producer envelope serialization and embedded Kafka publication
- MySQL Testcontainers integration for both inserts in one transaction
- Rollback when either insert fails
- Duplicate replay behavior
- Embedded Kafka transaction test proving `db.message` and input offset behavior
- `read_committed` visibility test
- Outbox success, retry, duplicate-window, and status-transition tests
- Full Gradle build

Tests must not connect to the user's home Kafka or MySQL services.

## Performance Comparison

The main comparison target is the complete asynchronous path:

```text
HTTP accepted -> reactive-messages -> consumer -> MySQL message + outbox commit -> db.message visible
```

Run Go and Kotlin separately against the same Kafka and MySQL versions with identical topic partition counts, replication factor, payload distribution, producer acknowledgements, consumer batch size, transaction batch size, database schema and indexes, connection-pool limits, retry policy, and host resource limits. Warm up each implementation before recording multiple fixed-duration runs.

Record throughput, HTTP p50/p95/p99 latency, end-to-end p50/p95/p99 latency, consumer lag, MySQL rows per second, CPU, resident memory, runtime GC metrics, Kafka transaction abort/retry counts, and duplicate/replay counts. The report must explicitly state that Go uses Confluent Go backed by native `librdkafka` through CGO, while Kotlin uses Reactor Kafka backed by the Java Kafka client. Results therefore compare deployable application stacks under equivalent guarantees, not language runtimes in isolation.

## Documentation and Repository Handling

- Update both READMEs in Korean with architecture, environment variables, local startup, guarantees, failure windows, and test commands.
- Preserve the user's uncommitted `application.yaml` changes unless the user explicitly requests otherwise. Integrate new configuration around those changes without silently restoring them.
- Do not initialize Git, create branches, or configure remotes in `kafka-go`.
- Commit reactive-kafka changes only after all tests and reviews pass, and do not push unless explicitly requested.
