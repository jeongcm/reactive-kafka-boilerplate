# Task 4 Review

## Verdicts

- Spec compliance: **PASS**
- Code quality: **CHANGES_REQUESTED**

The required functional endpoint, success contract, typed propagation, global `WebExceptionHandler`, safe five-field error bodies, committed-response rethrow, and real application-context coverage are present. Two edge classifications should be corrected, and the obsolete Jackson 2 dependency should be removed from this Boot 4/Jackson 3 application.

## Findings

### [MEDIUM] Framework HTTP errors are converted into misleading 500 responses

Exact lines: `src/main/kotlin/org/example/reactivekafka/adapter/input/web/error/GlobalErrorWebExceptionHandler.kt:18-20`, `src/main/kotlin/org/example/reactivekafka/adapter/input/web/error/GlobalErrorWebExceptionHandler.kt:54-74`, and `src/main/kotlin/org/example/reactivekafka/adapter/input/web/route/MessageRoute.kt:17-18`.

The highest-precedence handler claims every throwable, but `mapError` recognizes only the three task-owned categories and maps everything else to `500 INTERNAL_SERVER_ERROR`. That includes framework-generated HTTP exceptions such as the `ResponseStatusException(404)` produced when no functional route matches and `UnsupportedMediaTypeStatusException` produced for a non-JSON request body. The route's `accept(...)` predicate evaluates the request's `Accept` header, not its request `Content-Type`, so an unsupported body type can reach decoding and be reported as an internal server failure. The body still has the common shape, but the status/classification is false and turns client/protocol errors into server incidents. Preserve safe framework status semantics in the common envelope (with stable codes) or deliberately delegate unowned HTTP exceptions while retaining a common-format handler for them. Add application-context tests for at least unsupported media type and a non-matching route/method.

### [MEDIUM] An empty use-case result is misclassified as invalid input

Exact lines: `src/main/kotlin/org/example/reactivekafka/adapter/input/web/handler/MessageHandler.kt:16-30`.

`switchIfEmpty(InvalidMessageRequestException())` is attached after the entire request-to-publication chain. It correctly handles an empty body, but it also handles `PublishMessageUseCase.publish(...)` returning `Mono.empty()`. A valid request that receives no acknowledgement is therefore returned as `400 INVALID_REQUEST`, even though the request passed validation. Apply the empty-body fallback directly to `bodyToMono(...)`; treat an empty publication result as an unexpected/internal publication failure, and cover it with a focused test.

### [LOW] The runtime contains an unused Jackson 2 stack alongside Boot 4's Jackson 3 stack

Exact line: `build.gradle.kts:16` (contrasted with the Jackson 3 production mapper at `src/main/kotlin/org/example/reactivekafka/adapter/input/web/error/GlobalErrorWebExceptionHandler.kt:15,20-22`).

`com.fasterxml.jackson.module:jackson-module-kotlin` brings the Jackson 2 `com.fasterxml.jackson.databind` ecosystem, while Boot 4.1 configures and injects `tools.jackson.databind.ObjectMapper`. The implementation and integration test correctly use Boot's Jackson 3 mapper, so the Jackson 2 module is dead classpath weight and creates two independently versioned serialization stacks. Remove it unless a Jackson 2 consumer is identified; if Kotlin-specific Jackson 3 support is needed later, add the Boot/Jackson 3-compatible dependency rather than the old module.

## Compliance and Test Assessment

- `POST /api/v1/messages` is implemented with `RouterFunction + MessageHandler`; there are no annotated controllers or `@ControllerAdvice`.
- The success DTO contains the four required fields, returns JSON `201`, and `MessageRouteTest.kt:21-40` verifies the metadata and exactly one use-case call.
- `MessageHandler.kt:16-30` does not format errors; it propagates typed/reactive failures. Apart from the empty-result placement issue above, handler responsibilities are appropriately separated.
- `GlobalErrorWebExceptionHandler.kt:25-51` is a registered, highest-precedence functional WebFlux handler. It rethrows the original exception when committed at lines 26-28, uses Boot's configured Jackson 3 mapper, returns the exact common fields, and never returns exception messages.
- The specified validation, malformed/empty body, publication failure, and unexpected failure paths are correctly classified and sanitized. Logging contains only path, stable code, and exception class name, not cause text or credentials.
- `MessageErrorIntegrationTest.kt:23-44` uses a full `@SpringBootTest` application context and `WebTestClient.bindToApplicationContext`, so its requests traverse the actual registered functional routing and `WebExceptionHandler` chain. This is realistic evidence for the required paths, not merely a direct handler test.
- Existing XML evidence records 11 focused tests and 16 full-suite tests passing. Per review instructions, tests were not rerun.

## Summary

Task 4 meets its explicit required behavior, but framework-generated HTTP failures and an empty publication result are presently misclassified; the duplicate Jackson 2 runtime should also be cleaned up.
