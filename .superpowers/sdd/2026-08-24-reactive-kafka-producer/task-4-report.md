# Task 4 Report: Functional WebFlux Input Adapter and Global Error Format

## Status

Complete. `POST /api/v1/messages` is exposed through a functional `RouterFunction` and handler, successful publications return `201 Created` JSON metadata, and a globally registered functional WebFlux `WebExceptionHandler` renders the common five-field JSON error contract.

## Files

Created production files:

- `src/main/kotlin/org/example/reactivekafka/adapter/input/web/dto/PublishMessageRequest.kt`
- `src/main/kotlin/org/example/reactivekafka/adapter/input/web/dto/PublishMessageResponse.kt`
- `src/main/kotlin/org/example/reactivekafka/adapter/input/web/error/ApiErrorResponse.kt`
- `src/main/kotlin/org/example/reactivekafka/adapter/input/web/error/InvalidMessageRequestException.kt`
- `src/main/kotlin/org/example/reactivekafka/adapter/input/web/error/GlobalErrorWebExceptionHandler.kt`
- `src/main/kotlin/org/example/reactivekafka/adapter/input/web/handler/MessageHandler.kt`
- `src/main/kotlin/org/example/reactivekafka/adapter/input/web/route/MessageRoute.kt`

Modified production file:

- `src/main/kotlin/org/example/reactivekafka/configuration/ApplicationConfiguration.kt` — added the `MessageHandler` bean while preserving the Task 1-3 wiring.

Created test files:

- `src/test/kotlin/org/example/reactivekafka/adapter/input/web/route/MessageRouteTest.kt`
- `src/test/kotlin/org/example/reactivekafka/adapter/input/web/error/GlobalErrorWebExceptionHandlerTest.kt`
- `src/test/kotlin/org/example/reactivekafka/adapter/input/web/error/MessageErrorIntegrationTest.kt`

## Red/Green Evidence

### Route behavior

- RED: `./gradlew test --tests org.example.reactivekafka.adapter.input.web.route.MessageRouteTest`
- Observed failure: test compilation failed on the missing `MessageRoute` and `MessageHandler` types.
- GREEN: the same focused command passed after adding the request/response DTOs, typed validation exception, handler, route, and handler bean wiring.
- Protected behavior: JSON `201 Created` metadata, JSON content type, correct port arguments, and exactly one use-case invocation.

### Global error behavior

- RED: `./gradlew test --tests org.example.reactivekafka.adapter.input.web.error.GlobalErrorWebExceptionHandlerTest`
- After correcting the test's assertion imports, the intentional RED was test compilation failing because `GlobalErrorWebExceptionHandler` did not exist.
- GREEN: the same focused command passed after adding `ApiErrorResponse` and the global handler.
- Protected behavior: exact five-field response shape, numeric status, stable code, safe message, request path, JSON content type, sanitized 503/500 bodies, and rethrowing the original exception when the response is committed.

### Real WebFlux application context

- `./gradlew test --tests org.example.reactivekafka.adapter.input.web.error.MessageErrorIntegrationTest`
- Passed 5 tests through `WebTestClient.bindToApplicationContext` against a full `@SpringBootTest` reactive context.
- This proves the registered `WebExceptionHandler` participates in the actual functional routing/decoding chain for blank input, empty body, malformed JSON, publication failure, and unexpected failure.
- The test injects Boot's configured Jackson 3 `ObjectMapper`; successful `Instant` serialization verifies the production mapper integration.

### Required verification gates

- Focused: `./gradlew test --rerun-tasks --tests 'org.example.reactivekafka.adapter.input.web.*' --tests org.example.reactivekafka.ReactiveKafkaApplicationTest`
  - Result: `BUILD SUCCESSFUL`; 11 tests, 0 failures, 0 errors, 0 skipped.
- Full suite: `./gradlew test --rerun-tasks`
  - Result: `BUILD SUCCESSFUL`; 16 tests, 0 failures, 0 errors, 0 skipped.

## Deviations and Rulings Applied

- Adapted the plan's manual `AnnotationConfigApplicationContext` scaffold to a full Boot reactive application context with `@SpringBootTest`, `@MockitoBean`, and `WebTestClient.bindToApplicationContext`. This exercises Spring Framework 7's real registered handler chain and Boot auto-configuration instead of only directly invoking the handler.
- Used Boot 4.1's configured Jackson 3 type, `tools.jackson.databind.ObjectMapper`, in production. The obsolete explicit Jackson 2 Kotlin-module dependency was removed in Fix Round 1.
- Logged only request path, stable error code, and exception class name. Exception/root-cause messages are neither logged by this adapter nor returned to clients, preventing accidental credential/detail exposure.
- Added explicit empty-body, malformed-body, unexpected-failure, exact-field-set, JSON content-type, and committed-response tests beyond the plan's minimal examples.
- No controllers, `@ControllerAdvice`, Kafka types in the web adapter, persistence, consumers, outbox, transactions, README changes, live service calls, Git initialization, or commits were added.

## Self-Review

- Architecture: the route delegates to `MessageHandler`; the handler validates/maps and propagates typed/reactive errors; only the global `WebExceptionHandler` formats errors.
- Success contract: response contains `eventId`, `topic`, `partition`, and `offset`, is JSON, and is emitted only after the use case produces a result.
- Validation: blank key/payload, empty body, and malformed JSON resolve to common `400 INVALID_REQUEST` responses.
- Failure isolation: the web layer depends only on `MessagePublicationException`, not Kafka exceptions or client types.
- Sanitization: 503 and 500 responses use fixed safe messages; tests assert internal exception text is absent.
- Common format: tests compare the exact property-name set, so missing or additional common error fields are detected.
- Handler registration: the real application-context tests would fail if the component annotation/order, route bean, handler bean, mapper dependency, or exception propagation were removed.
- Mutation check: wrong route/status/content type/metadata, duplicate calls, removed blank validation, wrong error branch/code/message/path, extra response fields, leaked cause text, and missing committed-response rethrow are all covered by focused tests.

## Fix Round 1

### Findings addressed

- Framework HTTP errors now preserve their safe status semantics inside the common five-field envelope. The handler maps Spring's base `ErrorResponseException`, covering `ResponseStatusException` and other framework status carriers. Known framework statuses use stable `HttpStatus` enum names as codes and standard reason phrases as safe messages; unknown HTTP codes use `HTTP_<status>` and `HTTP request failed`. Framework 5xx failures retain the sanitized `INTERNAL_SERVER_ERROR` / `An unexpected error occurred` contract.
- Added real `@SpringBootTest` application-context coverage for `415 Unsupported Media Type` (`UNSUPPORTED_MEDIA_TYPE`, `Unsupported Media Type`) and a non-matching route returning `404 Not Found` (`NOT_FOUND`, `Not Found`). Both requests traverse functional routing and the registered global `WebExceptionHandler`.
- Moved the empty-request fallback directly onto `bodyToMono(...)`, before the validated request can invoke the use case. An empty publication result now raises an unexpected internal failure within the publication branch and is rendered as a sanitized common `500` response.
- Added focused `MessageHandlerTest` coverage for a valid request whose use case returns `Mono.empty()`, plus real application-context coverage for the resulting sanitized `500` response.
- Removed `implementation("com.fasterxml.jackson.module:jackson-module-kotlin")` from `build.gradle.kts`. Fresh dependency insight shows only `tools.jackson.core:jackson-databind:3.1.4`, supplied by Boot 4.1's Jackson starter, on the runtime classpath.

### Red/green evidence

- Framework-status RED: the two new real-context tests received `500 INTERNAL_SERVER_ERROR` instead of expected 415 and 404. After adding safe `ResponseStatusException` mapping, the focused `MessageErrorIntegrationTest` passed all cases.
- Base framework-error RED: a focused `ErrorResponseException(HttpStatus.CONFLICT)` test received 500 instead of the safe common 409 response. Broadening the mapping from the subclass to Spring's base `ErrorResponseException` made the test pass while retaining the real-context 404/415 behavior.
- Empty-publication RED: the integration test received `400 INVALID_REQUEST` for valid input backed by `Mono.empty()`, and the corrected focused handler fixture observed `InvalidMessageRequestException` rather than `IllegalStateException`. After scoping the two empty fallbacks to decoding and publication respectively, both focused tests passed.
- The first focused handler run exposed a test-fixture `ClassCastException` because Spring 7's `MockServerRequest.body(...)` expects a reactive body object for `bodyToMono`; changing the fixture to `Mono.just(PublishMessageRequest(...))` isolated the intended behavioral RED before the production fix.

### Verification

- Focused: `./gradlew test --rerun-tasks --tests 'org.example.reactivekafka.adapter.input.web.*' --tests org.example.reactivekafka.ReactiveKafkaApplicationTest`
  - Result: `BUILD SUCCESSFUL`; 16 tests, 0 failures, 0 errors, 0 skipped.
- Full suite: `./gradlew test --rerun-tasks`
  - Result: `BUILD SUCCESSFUL`; 21 tests, 0 failures, 0 errors, 0 skipped.
- Runtime serialization dependency: `./gradlew dependencyInsight --dependency jackson-databind --configuration runtimeClasspath`
  - Result: only Boot-managed Jackson 3 `tools.jackson.core:jackson-databind:3.1.4` is resolved; no `com.fasterxml.jackson.databind` stack remains.

### Fix-round self-review

- A removed `ErrorResponseException` branch regresses the base-type unit test and both new framework-status integration tests.
- Moving `switchIfEmpty` back to the end of the whole handler chain regresses both the focused empty-result test and its sanitized-500 integration test.
- Removing Boot's Jackson 3 mapper or its Java-time support regresses real-context error serialization, including `Instant`.
- Error bodies remain exactly five fields and never include framework exception reasons, use-case failure details, or the internal empty-result message.

## Concerns

- No functional concerns. The build continues to emit the pre-existing warning that `-Xannotation-default-target=param-property` is redundant for Kotlin 2.4, plus the JVM class-data-sharing warning during tests; neither affects test results or Task 4 behavior.
