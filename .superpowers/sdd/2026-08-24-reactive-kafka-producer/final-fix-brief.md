# Final Review Fix Brief

Work in `/Users/macbong/workspace/reactive-kafka`. Address every finding in `.superpowers/sdd/2026-08-24-reactive-kafka-producer/final-review.md` in one cohesive fix. Do not spawn subagents or initialize Git. Use apply_patch for edits.

## Binding rulings

### Reactor Kafka runtime compatibility

- Reactor Kafka remains required by user intent.
- Upgrade `io.projectreactor.kafka:reactor-kafka` from `1.3.23` to `1.3.25`.
- Add a test-scoped maintained Spring Kafka embedded-broker dependency compatible with Boot 4.1's managed Kafka client.
- Add an integration test that starts an embedded Kafka broker, creates the real configured `KafkaSender` using the exact runtime dependency graph, creates/uses a topic, publishes one record, and asserts non-null acknowledgement metadata with the expected topic, partition, and non-negative offset. Do not connect to the user's live broker or MySQL.
- Ensure the real sender is closed and broker/test resources are cleaned up.
- Rerun dependency insight and document the exact selected Kafka client/Reactor versions.
- If the embedded-broker API is incompatible, diagnose and implement the smallest equivalent in-process broker test; do not substitute a mocked sender.

### Strict textual JSON input

- Numeric, boolean, object, array, and null JSON values for either `key` or `payload` must return the exact common `400 INVALID_REQUEST` envelope and must not call the use case.
- Prevent Jackson scalar-to-string coercion explicitly in the web adapter. It is acceptable for the input adapter to decode Jackson 3 `JsonNode`, validate textual node types, and only then construct/use `PublishMessageRequest`.
- Preserve blank/empty/malformed handling and successful string requests.
- Add full application-context tests for wrong token types on both fields, preferably parameterized or dynamic without weakening exact response assertions.

### Safe publication diagnostics

- At the Kafka output adapter boundary, log `eventId` and the actual throwable for both `SenderResult.exception()` and reactive sender failures before wrapping.
- Never log key, payload, producer properties, database values, or credentials.
- Make `MessagePublicationException` carry `eventId: UUID` so correlation is testable and the web layer can still map it without Kafka types.
- Update existing tests and add a focused assertion that both failure paths preserve event ID and cause. A logging capture test is encouraged if stable; carrying/asserting event ID is mandatory.

### Configuration and documentation

- Add fail-fast non-blank validation for bootstrap servers, topic, and client ID without leaking values. Constructor validation is acceptable and avoids unnecessary validation dependencies.
- Extend configuration tests to assert bootstrap servers, client ID, key/value serializers, `acks=all`, idempotence, and rejection of each blank external property.
- Keep serializers, `acks=all`, and idempotence as non-overridable Kotlin safety invariants. Amend the design doc's configuration section so it accurately says YAML externalizes environment-specific server/broker/topic/client/R2DBC values while safety invariants are fixed in `KafkaProducerConfiguration`.
- Update README with ambiguous outcome semantics: `201` is positive acknowledgement, but client disconnect/non-201 may be ambiguous; a separate HTTP retry creates a new event ID and may duplicate; Kafka producer idempotence does not deduplicate separate HTTP requests.
- Document Reactor Kafka 1.3.25's discontinued status and say the embedded real-sender compatibility test is the release gate for this selected Boot/Kafka runtime, without overstating upstream support.

## Verification

- Run focused new tests, then `./gradlew clean test`, `./gradlew build`, Kafka dependency insight, and relevant Jackson dependency insight.
- Confirm no test touches live Kafka/MySQL.
- Scan for secrets/TODO/TBD and stale version/error wording.
- Write a full report to `.superpowers/sdd/2026-08-24-reactive-kafka-producer/final-fix-report.md` with status, files, exact commands/results/test count, dependency versions, deviations, and self-review.
- Return only status, one-line verification summary, and concerns.
