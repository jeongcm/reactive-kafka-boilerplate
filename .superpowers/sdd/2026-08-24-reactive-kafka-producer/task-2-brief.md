# Task 2 Brief: Domain Model and Application Ports

This task establishes the technology-independent core consumed by the Kafka and HTTP adapters in later tasks. Implement only Task 2 from `docs/superpowers/plans/2026-08-24-reactive-kafka-producer.md` in `/Users/macbong/workspace/reactive-kafka`.

Read the approved spec first: `/Users/macbong/workspace/reactive-kafka/docs/superpowers/specs/2026-08-24-reactive-kafka-producer-design.md`.

Required outputs and exact interfaces:

- `domain.message.Message(eventId: UUID, key: String, payload: String)`.
- `domain.message.PublishResult(eventId: UUID, topic: String, partition: Int, offset: Long)`.
- `application.port.input.PublishMessageUseCase.publish(key: String, payload: String): Mono<PublishResult>`.
- `application.port.output.MessagePublisher.publish(message: Message): Mono<PublishResult>`.
- `application.service.PublishMessageService(publisher)` implements the input port, generates a UUID, constructs `Message`, and delegates once to the output port.
- Add `PublishMessageServiceTest` covering event ID propagation, key/payload delegation, broker metadata propagation, completion, and exactly one publisher call.

Constraints:

- Domain and application code may use Kotlin/JDK types and Reactor `Mono`, but no Spring, HTTP, Kafka, or database types/annotations.
- Do not implement exceptions, Kafka adapters/config, HTTP types, README, persistence, or outbox.
- Use test-driven development: add/run the focused failing test, implement minimally, then rerun it.
- Preserve Task 1 files except for a correction proven necessary by the focused test.
- Directory is not a Git repository; do not initialize Git or commit.
- Do not spawn subagents.
- Use apply_patch for edits.

Write the full report to `/Users/macbong/workspace/reactive-kafka/.superpowers/sdd/2026-08-24-reactive-kafka-producer/task-2-report.md` containing status, files changed, commands/results, deviations, and self-review. Return only status, one-line test summary, and concerns.
