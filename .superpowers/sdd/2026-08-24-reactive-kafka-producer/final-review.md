# Final Whole-Project Review

## Overall verdict

**CHANGES_REQUIRED**

The hexagonal dependency direction, functional WebFlux flow, acknowledgement mapping, common error envelope, R2DBC scope boundary, and documented happy path are all substantially correct. The existing reports record a clean 21-test build and executable Boot JAR, and those tests were not rerun for this review. Release readiness is nevertheless blocked by three cross-task issues: the resolved Boot 4/Reactor Kafka stack is not an upstream-aligned or broker-tested combination, scalar JSON values can bypass the textual-field contract, and the required publication diagnostics do not include either the event ID or the failure cause.

## Critical findings

None.

## Important findings

### [IMPORTANT] The resolved Boot 4 / Reactor Kafka runtime is outside an upstream-aligned compatibility set

**Locations:** `build.gradle.kts:2-5`, `build.gradle.kts:17`, `src/test/kotlin/org/example/reactivekafka/ReactiveKafkaApplicationTest.kt:6-12`, `src/test/kotlin/org/example/reactivekafka/adapter/output/kafka/ReactorKafkaMessagePublisherTest.kt:19-77`.

`reactor-kafka:1.3.23` was published against Kafka Clients 3.6.0 and Reactor Core 3.4.x, while the recorded Boot 4.1 resolution selects Kafka Clients 4.2.1 and Boot's Reactor 2025.0 line. The context test proves only that the lazily initialized sender bean can be constructed; every send-path test replaces `KafkaSender` with a mock, so no current test loads the real producer path against the resolved client or a broker. This matters because Reactor Kafka 1.3.23 has a documented Kafka 4 binary incompatibility in its receiver API, 1.3.25 subsequently moved its Kafka baseline to 3.9.1 and fixed the affected constructor usage, and the Reactor Kafka project is now discontinued. The application is producer-only, so the published receiver failure is not proof that this exact send path crashes; it is proof that the selected jar/client combination is not generally compatible, while this project has no evidence for the narrower producer subset.

Upstream evidence: [Reactor Kafka 1.3.23 / Kafka 4 incompatibility](https://github.com/reactor/reactor-kafka/issues/420), [1.3.25 release changes](https://github.com/reactor/reactor-kafka/releases), [project discontinuation notice](https://github.com/reactor/reactor-kafka), and [Boot 4.1's Reactor generation](https://github.com/spring-projects/spring-boot/wiki/Spring-Boot-4.1-Release-Notes).

**Concrete fix:** choose and enforce a supported dependency policy before release. At minimum, move to Reactor Kafka 1.3.25, explicitly inspect/lock the Kafka Client and Reactor versions that will ship, and add a Kafka-backed integration test that creates the real `KafkaSender`, sends one record, and asserts the returned topic/partition/offset using the exact runtime classpath. Because Reactor Kafka is discontinued and does not have a release aligned with Boot 4.1's Reactor generation, the safer long-term fix is to use a maintained producer integration (or wrap the official Kafka producer future reactively) while preserving the output port. If Reactor Kafka is a non-negotiable requirement, document the unsupported combination and make the real-broker compatibility test a release gate.

### [IMPORTANT] Non-text JSON scalars can be accepted as valid `key` and `payload`

**Locations:** `src/main/kotlin/org/example/reactivekafka/adapter/input/web/dto/PublishMessageRequest.kt:3-6`, `src/main/kotlin/org/example/reactivekafka/adapter/input/web/handler/MessageHandler.kt:16-24`, `src/test/kotlin/org/example/reactivekafka/adapter/input/web/error/MessageErrorIntegrationTest.kt:46-73`.

The contract requires non-blank textual fields, but the request is bound directly to `String` properties and validation checks only `isBlank()`. The resolved Jackson 3.1.4 `StringDeserializer` defaults scalar coercion to `TryConvert`, so JSON such as `{"key":123,"payload":true}` becomes non-blank strings and reaches Kafka instead of producing `400 INVALID_REQUEST`. Existing integration coverage checks blank, empty, and malformed bodies, but not wrong JSON token types.

**Concrete fix:** enforce token type before string validation. A focused solution is to decode a request shape that retains `JsonNode` values and require both fields to be textual before constructing `PublishMessageRequest`; alternatively register strict Jackson coercion rules for `String`/`LogicalType.Textual` for integer, float, and boolean input. Add full-context tests for numeric, boolean, object, array, and null values for each field, all asserting the exact five-field `400 INVALID_REQUEST` response and zero use-case calls.

### [IMPORTANT] Publication failure logs omit both the event ID and the failure cause required by the design

**Locations:** `src/main/kotlin/org/example/reactivekafka/adapter/output/kafka/ReactorKafkaMessagePublisher.kt:16-35`, `src/main/kotlin/org/example/reactivekafka/adapter/input/web/error/GlobalErrorWebExceptionHandler.kt:32-38`, `src/main/kotlin/org/example/reactivekafka/application/exception/MessagePublicationException.kt:1-3`. Authoritative requirement: `docs/superpowers/specs/2026-08-24-reactive-kafka-producer-design.md:141-148`.

The only error log records request path, stable code, and exception class name. It deliberately does not pass the throwable to the logger, and no layer logs `message.eventId`. As a result, a failed broker publication cannot be correlated to its generated event identity and operators get no stack trace/root cause, contrary to the explicit requirement that logs include event ID and failure cause. HTTP responses are correctly sanitized; improving server-side diagnostics does not require exposing broker details to clients.

**Concrete fix:** log at the Kafka adapter boundary, where both `message.eventId` and the actual sender exception are available. For both `SenderResult.exception()` and reactive sender failures, emit a structured error such as `logger.error("Message publication failed: eventId={}", message.eventId, cause)` before wrapping it. Do not log key, payload, producer property maps, URLs, usernames, or passwords. Add a focused logging assertion (or make `MessagePublicationException` carry `eventId` and assert it) so the correlation requirement cannot silently regress.

## Minor findings

### [MINOR] The README does not state the ambiguous-outcome and duplicate-request boundary

**Locations:** `README.md:98-105`, `README.md:133-135`, `src/main/kotlin/org/example/reactivekafka/adapter/output/kafka/ReactorKafkaMessagePublisher.kt:22-35`.

The README accurately says that `201` is emitted after a broker acknowledgement, but it does not state the inverse: a client disconnect or failure to receive the HTTP response can occur after Kafka accepted the record. Retrying the HTTP request then creates a new UUID and can publish a second record. Kafka producer idempotence protects the producer's internal retries within a producer session; it does not deduplicate separate HTTP requests.

**Concrete fix:** add a short delivery-semantics paragraph explaining that `201` is positive acknowledgement, non-`201`/network loss can be ambiguous from the client's perspective, and separate HTTP retries are not exactly-once. If caller-level deduplication is required, accept a caller idempotency/event key and persist or otherwise deduplicate it; do not imply that `enable.idempotence=true` alone solves request replay.

### [MINOR] External producer configuration is not validated and bad values fail only on first use

**Locations:** `src/main/kotlin/org/example/reactivekafka/configuration/KafkaProducerProperties.kt:5-10`, `src/main/kotlin/org/example/reactivekafka/configuration/KafkaProducerConfiguration.kt:14-29`, `src/test/kotlin/org/example/reactivekafka/configuration/KafkaProducerConfigurationTest.kt:7-16`.

`bootstrapServers`, `topic`, and `clientId` accept blank environment values. Because the producer is lazy, the recorded context test can pass and the service can start even though every publication will fail later. The configuration test checks only `acks` and idempotence, not the external values or serializer wiring.

**Concrete fix:** add fail-fast validation (`@Validated` plus non-blank constraints, or equivalent constructor checks) and configuration-binding tests for blank bootstrap servers/topic/client ID. Extend the options test to assert bootstrap servers, client ID, and key/value serializer classes.

### [MINOR] `application.yaml` does not contain all producer settings named by the authoritative design

**Locations:** `src/main/resources/application.yaml:12-17`, `src/main/kotlin/org/example/reactivekafka/configuration/KafkaProducerConfiguration.kt:17-24`. Authoritative requirement: `docs/superpowers/specs/2026-08-24-reactive-kafka-producer-design.md:115-128`.

The implementation safely hard-codes the serializers, `acks=all`, and idempotence in Kotlin, but the design explicitly says `application.yaml` includes them. This is documentation/configuration drift rather than a current delivery defect, and making the safety values freely overrideable would weaken the global constraints.

**Concrete fix:** either amend the authoritative design to say that environment-specific values are in YAML while serializers and safety invariants are fixed in code, or bind those settings and validate/reject anything other than the required serializers, `all`, and `true`. Keep the configuration test as the invariant gate.

## Whole-project assessment

- **Architecture:** Pass. Domain/application remain free of HTTP and Kafka client types; the functional web adapter calls the input port and the Kafka adapter implements the output port. Spring-specific wiring stays in configuration.
- **Reactive correctness:** Pass with the compatibility qualification above. The request chain is non-blocking, empty request and empty use-case outcomes are separately classified, and `single()` requires exactly one sender result. `201` is constructed only after a successful `SenderResult` is mapped.
- **Kafka acknowledgement semantics:** The code correctly inspects both `SenderResult.exception()` and reactive errors, maps broker metadata, configures `acks=all` and idempotence, and does not add transactions. Caller-visible retry ambiguity needs documentation.
- **HTTP errors:** Strong coverage exists for blank/empty/malformed bodies, 404, 415, publication failure, unexpected failure, and empty publication result, all through the real Boot context. Strict JSON token-type coverage is missing.
- **Configuration/security:** No production broker/database secret was found; committed values are documented local-development defaults. HTTP error bodies are sanitized. Publication diagnostics need safe event correlation and a real cause, while external Kafka values should fail fast.
- **Boot 4:** Jackson 3 imports and the removal of the Jackson 2 mapper stack are correct. Reactor Kafka dependency alignment remains unresolved and is not exercised by the existing tests.
- **Tests/evidence:** Recorded evidence is 21 passing tests plus a successful executable build. The tests are good at adapter mapping and HTTP error contracts, but they do not use a real Kafka sender/broker, do not reject scalar-to-string coercion, and do not verify required log correlation.
- **README:** Setup, variables, architecture, API examples, error envelope, R2DBC deferral, LAN listener caveat, and outbox scope match the implementation. The HTTP/Kafka retry ambiguity should be added.

