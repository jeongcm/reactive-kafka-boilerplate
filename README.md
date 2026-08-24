# Reactive Kafka Producer

Spring WebFlux functional API that accepts a message and publishes one Kafka record through Reactor Kafka. It returns `201 Created` only after the Kafka producer receives broker acknowledgement metadata. The project demonstrates a small Hexagonal Architecture producer; it does not include a Kafka consumer, persistence implementation, authentication, or deployment configuration.

## Architecture

```text
org.example.reactivekafka
├── domain/message
│   ├── Message.kt
│   └── PublishResult.kt
├── application
│   ├── exception/MessagePublicationException.kt
│   ├── port
│   │   ├── input/PublishMessageUseCase.kt
│   │   └── output/MessagePublisher.kt
│   └── service/PublishMessageService.kt
├── adapter
│   ├── input/web
│   │   ├── dto
│   │   ├── error
│   │   ├── handler
│   │   └── route
│   └── output/kafka/ReactorKafkaMessagePublisher.kt
└── configuration
    ├── ApplicationConfiguration.kt
    ├── KafkaProducerConfiguration.kt
    └── KafkaProducerProperties.kt
```

Dependency direction is deliberately inward at the ports:

```text
Web adapter -> input port -> application service -> output port <- Kafka adapter
```

The domain and application layers do not depend on HTTP or Kafka client types. Spring configuration connects the adapters to the ports.

## Prerequisites

- Java 21
- A reachable Kafka broker and destination topic
- MySQL is optional for this version. R2DBC configuration is present for later work, but no repository, schema, database operation, or outbox exists yet.

## Environment variables

Environment-specific runtime values are externalized through `src/main/resources/application.yaml`.

| Variable | Default | Purpose |
|---|---|---|
| `SERVER_PORT` | `8080` | HTTP server port |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka bootstrap broker address |
| `KAFKA_TOPIC` | `reactive-messages` | Destination topic |
| `KAFKA_CLIENT_ID` | `reactive-kafka-producer` | Kafka producer client ID |
| `R2DBC_URL` | `r2dbc:mysql://localhost:3306/reactive_kafka` | Future MySQL R2DBC connection URL |
| `R2DBC_USERNAME` | `reactive_kafka` | Future MySQL username |
| `R2DBC_PASSWORD` | `reactive_kafka` | Future MySQL password |

The R2DBC values are local development defaults only; use environment variables for real credentials. They configure connectivity but are unused in the current producer-only scope.

Kafka bootstrap servers, topic, and client ID must be non-blank and are rejected during configuration binding when blank. The string serializers, `acks=all`, and producer idempotence are fixed safety invariants in `KafkaProducerConfiguration`; environment variables cannot override them.

### Desktop Kafka on a LAN

For a broker running elsewhere on the local network, for example:

```bash
export KAFKA_BOOTSTRAP_SERVERS=192.168.0.20:9092
export KAFKA_TOPIC=reactive-messages
./gradlew bootRun
```

Kafka returns the addresses in its `advertised.listeners` configuration after bootstrap. Those advertised addresses must also be reachable from the Mac running this application; otherwise a successful initial connection can still fail when the producer tries to send.

## Run and verify

Start the application after Kafka and its topic are reachable:

```bash
./gradlew bootRun
```

Run the test suite or make the complete executable build:

```bash
./gradlew test
./gradlew build
```

`build` produces the Spring Boot executable JAR in `build/libs/`.

## Publish a message

```bash
curl -i -X POST http://localhost:8080/api/v1/messages \
  -H 'Content-Type: application/json' \
  -d '{"key":"customer-1","payload":"hello kafka"}'
```

On broker acknowledgement, the response is `201 Created` and has this shape (the event ID, partition, and offset are examples):

```http
HTTP/1.1 201 Created
Content-Type: application/json

{"eventId":"7e57d004-2b97-4d48-bf87-67dc8b31af63","topic":"reactive-messages","partition":0,"offset":11}
```

`key` and `payload` must both be non-blank text values.

## Errors

Every handled error is JSON with exactly these five fields:

```json
{
  "timestamp": "2026-08-24T00:00:00Z",
  "status": 400,
  "code": "INVALID_REQUEST",
  "message": "key and payload must be non-blank",
  "path": "/api/v1/messages"
}
```

The application maps the principal producer errors as follows:

| HTTP status | Code | Meaning |
|---|---|---|
| `400 Bad Request` | `INVALID_REQUEST` | Empty, malformed, or invalid request data |
| `503 Service Unavailable` | `MESSAGE_PUBLICATION_FAILED` | Kafka publication failed; broker details are not exposed |
| `500 Internal Server Error` | `INTERNAL_SERVER_ERROR` | Unexpected server failure; internal details are not exposed |

Safe framework HTTP statuses are preserved in the same five-field response—for example, unsupported media type remains `415` and an unmatched route remains `404`—with a stable framework-derived code and message.

## Producer semantics

The Kafka producer is configured with `acks=all` and idempotence enabled. A successful API response means the producer received broker acknowledgement for that individual record and returns its topic, partition, and offset. This is not a cross-system transaction: no Kafka transaction manager is configured because each request sends one independent record and waits for its acknowledgement.

`201 Created` is a positive acknowledgement, but the inverse is not definitive: a client disconnect or a response other than `201` can leave the publication outcome ambiguous from the caller's perspective. Retrying as a separate HTTP request creates a new event ID and can publish a duplicate record. Kafka producer idempotence protects the producer's internal retries; it does not deduplicate separate HTTP requests. Caller-level replay protection would require a stable caller-supplied idempotency key and a corresponding deduplication design.

## Reactor Kafka runtime compatibility

This project retains Reactor Kafka by design and uses Reactor Kafka 1.3.25. The Reactor Kafka project is discontinued, and this project does not claim that the selected Spring Boot 4.1.0, Kafka Clients 4.2.1, and Reactor Kafka 1.3.25 combination has continuing upstream support. `ReactorKafkaRuntimeCompatibilityTest` starts an in-process Spring Kafka broker, creates the real configured `KafkaSender`, publishes a record, and verifies broker acknowledgement metadata. That test is the release gate for the selected producer runtime combination.

## Deferred consumer and outbox scope

A future consumer that only stores an incoming Kafka message does not, by itself, require an outbox. Use an outbox when one database state change must also arrange publication of a subsequent event: commit the business state and outbox row in the same R2DBC transaction, then publish pending outbox records separately with idempotent consumer handling.
