# Reactive Kafka Producer Design

## Goal

Build a Spring Boot Kotlin application that accepts a message over an HTTP functional endpoint, publishes it to Kafka with Reactor Kafka, and returns the broker acknowledgement metadata. Organize the code using Hexagonal Architecture and prepare environment-driven R2DBC MySQL configuration for later persistence work.

## Scope

### Included

- Spring Boot and WebFlux application bootstrap
- Functional WebFlux `route + handler` HTTP API
- Reactor Kafka producer
- Kafka broker acknowledgement handling
- Hexagonal package boundaries with input and output ports
- Environment-driven Kafka producer configuration
- Environment-driven R2DBC MySQL configuration and required dependencies
- Unit and HTTP integration tests
- Project README with setup, configuration, execution, API examples, architecture, and testing instructions

### Excluded

- Kafka consumer
- Database repositories and schema
- Outbox table or publisher
- Kafka transaction manager
- Authentication and authorization
- Deployment configuration

## Architecture

The application uses Hexagonal Architecture. Domain and application code do not depend on HTTP or Kafka APIs. Input and output adapters translate between external technology types and application-owned types.

```text
org.example.reactivekafka
├── domain
│   └── message
│       ├── Message.kt
│       └── PublishResult.kt
├── application
│   ├── port
│   │   ├── input
│   │   │   └── PublishMessageUseCase.kt
│   │   └── output
│   │       └── MessagePublisher.kt
│   ├── service
│   │   └── PublishMessageService.kt
│   └── exception
│       └── MessagePublicationException.kt
├── adapter
│   ├── input
│   │   └── web
│   │       ├── route
│   │       │   └── MessageRoute.kt
│   │       ├── handler
│   │       │   └── MessageHandler.kt
│   │       └── dto
│   │           ├── PublishMessageRequest.kt
│   │           └── PublishMessageResponse.kt
│   │       └── error
│   │           ├── ApiErrorResponse.kt
│   │           ├── InvalidMessageRequestException.kt
│   │           └── GlobalErrorWebExceptionHandler.kt
│   └── output
│       └── kafka
│           └── ReactorKafkaMessagePublisher.kt
└── configuration
    ├── ApplicationConfiguration.kt
    ├── KafkaProducerConfiguration.kt
    └── KafkaProducerProperties.kt
```

Dependency direction:

```text
Web adapter -> input port -> application service -> output port <- Kafka adapter
```

## Components

### Domain

`Message` represents the technology-independent message accepted by the use case. It contains an application-generated event ID, message key, and payload.

`PublishResult` represents a successful Kafka acknowledgement and contains the event ID, topic, partition, and offset. It contains no Kafka client types.

### Application

`PublishMessageUseCase` is the input port called by the HTTP adapter.

`MessagePublisher` is the output port required by the application service.

`PublishMessageService` creates the event identity and delegates publication through `MessagePublisher`. It returns a reactive `Mono<PublishResult>` without depending on Kafka APIs.

### Input adapter

`MessageRoute` exposes `POST /api/v1/messages` using Spring WebFlux functional routing.

`MessageHandler` validates and converts `PublishMessageRequest`, invokes the input port, and maps the result to `PublishMessageResponse`. It raises typed exceptions and does not construct error responses itself.

The request contains a non-blank `key` and non-blank textual `payload`. A successful request returns `201 Created` with the event ID and Kafka record metadata.

### Output adapter

`ReactorKafkaMessagePublisher` implements `MessagePublisher`. It converts the domain message to a Kafka `ProducerRecord`, sends it using `KafkaSender`, checks `SenderResult.exception()`, converts `RecordMetadata` into `PublishResult`, and maps Kafka-specific failures to the application-owned `MessagePublicationException`.

### Configuration

`KafkaProducerConfiguration` binds Kafka settings and creates `SenderOptions` and `KafkaSender` beans. Producer acknowledgement mode is `all`, and idempotence is enabled. No Kafka transaction manager is configured because each request publishes one independent record and waits for the broker acknowledgement.

Spring Boot auto-configuration prepares MySQL R2DBC connectivity from `spring.r2dbc.*`; no redundant custom configuration class or connection factory bean is created. No repository or database operation is implemented in this scope.

`ApplicationConfiguration` explicitly connects the use case service to its output port implementation when component scanning alone would hide architectural wiring.

## Configuration

`application.yaml` exposes environment-specific defaults through environment-variable placeholders. It includes:

- server port
- Kafka bootstrap servers
- producer topic
- producer client ID
- R2DBC MySQL URL
- R2DBC username and password

Kafka bootstrap servers, producer topic, and producer client ID must be non-blank. The string serializers, `acks=all`, and idempotence are non-overridable safety invariants fixed in `KafkaProducerConfiguration`. Credentials are not committed. Local environment-specific values are supplied with environment variables.

## Request Flow

1. The client sends `POST /api/v1/messages`.
2. The route dispatches the request to `MessageHandler`.
3. The handler validates and maps the HTTP DTO to an application command or domain value.
4. `PublishMessageService` calls the Kafka output port.
5. The Kafka adapter publishes the record and waits reactively for the configured broker acknowledgement.
6. The adapter maps Kafka metadata to `PublishResult`.
7. The handler returns `201 Created` containing `eventId`, `topic`, `partition`, and `offset`.

## Error Handling

- A global functional-WebFlux `WebExceptionHandler` renders every handled failure using `ApiErrorResponse`; `@ControllerAdvice` is not used because the API uses functional routes rather than annotated controllers.
- The common response contains `timestamp`, numeric `status`, stable `code`, safe `message`, and request `path`.
- Malformed JSON or invalid fields return `400 Bad Request` with code `INVALID_REQUEST`.
- Kafka publication failures are mapped to `503 Service Unavailable` with code `MESSAGE_PUBLICATION_FAILED`, without exposing internal broker details.
- Unexpected failures return `500 Internal Server Error` with code `INTERNAL_SERVER_ERROR`.
- Logs include the event ID and failure cause but never database credentials.

## Persistence and Future Outbox Work

R2DBC configuration is preparatory only. A consumer that merely persists an incoming Kafka message does not need an outbox. If the future consumer must atomically persist business state and arrange publication of a subsequent event, it can store both business changes and an outbox record in one R2DBC transaction. A separate publisher can then deliver pending outbox records with idempotent consumer handling.

## Testing

- Domain and application unit tests verify delegation and result propagation without Kafka.
- Kafka adapter tests verify record mapping and success/failure result handling using test doubles where practical.
- A release-gate compatibility test starts an in-process broker and exercises the real configured `KafkaSender` against the selected Reactor Kafka and Kafka Client runtime versions.
- WebFlux route tests use `WebTestClient` with a mocked input port to verify success, validation failure, and publication failure responses.
- The Gradle test task is the completion gate.

## README

The README documents prerequisites, architecture, environment variables, local execution, a sample `curl` request and response, test commands, error behavior, and the deferred consumer/outbox scope.
