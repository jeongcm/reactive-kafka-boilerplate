# Task 4 Brief: Functional WebFlux Input Adapter and Global Error Format

This task exposes the verified publish use case through a functional WebFlux endpoint and implements one global error format suitable for functional routing. Work in `/Users/macbong/workspace/reactive-kafka`.

Read first:

- Approved spec: `/Users/macbong/workspace/reactive-kafka/docs/superpowers/specs/2026-08-24-reactive-kafka-producer-design.md`
- Task 4 in the plan: `/Users/macbong/workspace/reactive-kafka/docs/superpowers/plans/2026-08-24-reactive-kafka-producer.md`

Binding architecture decisions:

- Functional `RouterFunction + Handler`; do not introduce annotated controllers or `@ControllerAdvice`.
- `POST /api/v1/messages`, accepting JSON `{ "key": "...", "payload": "..." }`.
- Blank key/payload and malformed/empty JSON are invalid.
- On success invoke `PublishMessageUseCase` and return `201 Created` JSON with `eventId`, `topic`, `partition`, and `offset`.
- Handler must not format error responses. It raises/propagates typed errors.
- Use a global functional WebFlux `WebExceptionHandler` under `adapter.input.web.error`.
- Common error JSON must contain exactly the common fields `timestamp`, numeric `status`, stable `code`, safe `message`, and request `path` (additional fields are not needed).
- Invalid/malformed input: HTTP 400, `INVALID_REQUEST`, safe message `key and payload must be non-blank` for field validation. A safe generic invalid-body message is acceptable for malformed JSON if the format/code remain exact.
- `MessagePublicationException`: HTTP 503, `MESSAGE_PUBLICATION_FAILED`, `Message publication is temporarily unavailable`.
- Unexpected exceptions: HTTP 500, `INTERNAL_SERVER_ERROR`, `An unexpected error occurred`; never expose internal exception messages.
- The output adapter already emits application-owned `MessagePublicationException`; do not make the web adapter know Kafka types.

Required files are the DTO, handler, route, error DTO/exception/global handler, handler bean wiring, route tests, global error unit tests, and a real application-context WebTestClient test proving the registered global handler participates in functional routing.

Testing requirements:

- Verify `201` response metadata and exactly one use-case call.
- Verify blank input yields the five-field common `400` response.
- Verify publication failure yields the five-field common `503` response.
- Verify malformed JSON yields common `400`.
- Verify unexpected failure yields sanitized common `500` without the exception text.
- Verify response content type is JSON.
- Run focused web tests, application context test, then full suite.

Rulings:

- The plan's test-context scaffolding may need adaptation for Spring Framework 7. Preserve externally observable behavior and test the actual registered `WebExceptionHandler`, not only direct method calls.
- The global handler must rethrow if the response is already committed.
- Use Boot's configured `ObjectMapper` in production so `Instant` serialization works.
- Log errors without credentials or returning root-cause text to clients.
- Preserve Tasks 1-3 interfaces. Do not add persistence, consumers, outbox, transactions, README, or live service calls.
- No Git initialization/commits. Do not spawn subagents. Use apply_patch for edits.

Write the full report to `/Users/macbong/workspace/reactive-kafka/.superpowers/sdd/2026-08-24-reactive-kafka-producer/task-4-report.md` with status, files, red/green tests, deviations, and self-review. Return only status, one-line test summary, and concerns.
