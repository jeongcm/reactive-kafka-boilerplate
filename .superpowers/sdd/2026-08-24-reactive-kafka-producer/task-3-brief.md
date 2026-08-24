# Task 3 Brief: Reactor Kafka Output Adapter and Configuration

This task connects the verified application output port to Reactor Kafka while keeping Kafka types out of domain/application. Work only in `/Users/macbong/workspace/reactive-kafka` and implement Task 3 from the approved plan.

Read first:

- Spec: `/Users/macbong/workspace/reactive-kafka/docs/superpowers/specs/2026-08-24-reactive-kafka-producer-design.md`
- Task 3 plan section: `/Users/macbong/workspace/reactive-kafka/docs/superpowers/plans/2026-08-24-reactive-kafka-producer.md`

Required production outputs:

- `application.exception.MessagePublicationException(cause)` owned by application and containing no Kafka type.
- `adapter.output.kafka.ReactorKafkaMessagePublisher(sender, topic)` implementing `MessagePublisher`.
- Convert `Message` to a Kafka record with its key/payload and event ID correlation metadata.
- Await exactly one `SenderResult`; on success map event ID, topic, partition, and offset into `PublishResult`; wrap sender results and reactive send failures in `MessagePublicationException`.
- `configuration.KafkaProducerProperties` bound to `app.kafka.producer` with `bootstrapServers`, `topic`, and `clientId`.
- `configuration.KafkaProducerConfiguration` creating shared `SenderOptions<String,String>` and `KafkaSender<String,String>` beans with String serializers, `acks=all`, and idempotence enabled.
- `configuration.ApplicationConfiguration` explicitly wires `MessagePublisher` and `PublishMessageUseCase` without annotations in application/domain.

Required tests:

- Adapter success maps broker metadata and preserves correlation event ID.
- Adapter `SenderResult.exception()` becomes `MessagePublicationException`.
- Add coverage that an upstream `sender.send(...)` reactive error also becomes `MessagePublicationException` if practical with the resolved API.
- Configuration asserts `acks=all` and idempotence `true`.
- Run focused tests, the context test, and the full suite.

Rulings:

- The exact MockK generic syntax and Kafka `RecordMetadata` constructor in the plan may differ from resolved Spring Boot 4.1/Kafka client APIs. Preserve behavior/assertions and adapt test construction to the actual compile-time API.
- Do not configure Kafka transactions.
- Do not connect to a real broker.
- Do not implement HTTP, consumer, persistence repositories, outbox, or README.
- Preserve Task 1/2 interfaces unless compilation proves a minimal correction necessary; document any correction.
- No Git initialization/commits. Do not spawn subagents. Use apply_patch for edits.

Write the full report to `/Users/macbong/workspace/reactive-kafka/.superpowers/sdd/2026-08-24-reactive-kafka-producer/task-3-report.md` with status, changed files, tests/commands, deviations, and self-review. Return only status, one-line test summary, and concerns.
