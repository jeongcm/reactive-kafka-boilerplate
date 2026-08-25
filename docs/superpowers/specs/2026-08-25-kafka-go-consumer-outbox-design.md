# Kafka Go Producer and Reactive Consumer Outbox Design

## Goal

Build a Go producer with the same HTTP-to-Kafka behavior as the Kotlin producer, then extend the Kotlin application with an effectively-once MySQL consumer, a transactional `db.message` result event, and an independent `outbox-events` publisher.

## Scope

### Included

- A Go HTTP producer in `/Users/macbong/workspace/kafka-go`
- The same `POST /api/v1/messages` contract in Go and Kotlin
- A shared JSON event envelope containing a stable `eventId`
- Spring Boot downgrade from 4.1.0 to 3.5.16
- Jackson 3 to Jackson 2 migration required by Spring Boot 3.5
- Reactor Kafka input consumer
- R2DBC MySQL persistence
- Atomic insertion of original message and outbox record
- Unique constraints on source data and outbox source event IDs
- Kafka-transactional publication to `db.message` together with input offset commit
- Independent polling Outbox Publisher to `outbox-events`
- Database migrations
- Korean comments for non-obvious transaction and idempotency decisions
- Unit, integration, transaction, and compatibility tests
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

## Go Producer

### Package Structure

```text
kafka-go
├── cmd/server/main.go
├── internal/domain/message.go
├── internal/application
│   ├── port.go
│   └── service.go
├── internal/adapter/http
│   ├── handler.go
│   └── response.go
├── internal/adapter/kafka/publisher.go
├── internal/config/config.go
├── go.mod
└── README.md
```

### Behavior

- Use the standard `net/http` router.
- Use `github.com/segmentio/kafka-go` for Kafka publication.
- Generate the UUID and UTC timestamp in the application service.
- Serialize `MessageEvent` as JSON.
- Set the Kafka record key to the request key.
- Configure required acknowledgements for all replicas and idempotent-safe synchronous publication behavior supported by the library.
- Return `201 Created` only after `WriteMessages` succeeds.
- Return the same success fields as Kotlin: `eventId`, `topic`, `partition`, and `offset`. Wrap a synchronous `kafka.Writer` with its `Completion` callback, correlate each message through `WriterData`, and return the broker-populated partition and offset. The wrapper must be concurrency-safe and must not fabricate metadata when completion fails or is missing.
- Return a stable common JSON error envelope.
- Use dependency injection around a publisher interface so HTTP and application behavior are tested without Kafka.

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

The relay is at-least-once. Downstream deduplication by event ID is required.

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

Kafka transactional IDs must be unique per running instance. An instance identifier is appended to the configured prefix.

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
- Kafka publisher mapping using an injected writer abstraction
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

## Documentation and Repository Handling

- Update both READMEs in Korean with architecture, environment variables, local startup, guarantees, failure windows, and test commands.
- Preserve the user's uncommitted `application.yaml` changes unless the user explicitly requests otherwise. Integrate new configuration around those changes without silently restoring them.
- Do not initialize Git, create branches, or configure remotes in `kafka-go`.
- Commit reactive-kafka changes only after all tests and reviews pass, and do not push unless explicitly requested.
