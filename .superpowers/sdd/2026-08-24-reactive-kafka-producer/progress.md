# SDD ledger — plan: docs/superpowers/plans/2026-08-24-reactive-kafka-producer.md

## Setup rulings

- Ruling: Work directly in `/Users/macbong/workspace/reactive-kafka` because the project is not a Git repository, so an isolated git worktree, BASE commits, review-package commit ranges, and task commits are unavailable. Reviews will inspect explicit file lists and filesystem snapshots instead. Cost if wrong: changes cannot be separated or reverted by commit.
- Ruling: Execute implementation tasks sequentially with one implementer at a time because later tasks consume interfaces produced by earlier tasks.

## Pre-flight interface scan

| Producer | Consumer/shared surface | Finding | Ruling |
|---|---|---|---|
| Task 1 | Tasks 2-5: Gradle build, Boot entry point, application.yaml | Boot 4.1.0 and Reactor Kafka 1.3.23 may expose dependency/API incompatibilities only at compile time. | Task 1 establishes dependency resolution; later agents must preserve the verified versions unless compilation proves a correction necessary. |
| Task 2 | Tasks 3-4: Message, PublishResult, input/output port signatures | Interfaces and types are consistent with the spec. | Use exact package names and signatures from the task brief. |
| Task 3 | Task 4: MessagePublicationException | The application-owned exception avoids coupling the web adapter to Kafka. | Preserve application ownership; the Kafka adapter wraps technology errors. |
| Task 3 | Task 1: application.yaml and configuration properties | YAML keys match `KafkaProducerProperties`. | Preserve `app.kafka.producer.*` names. |
| Task 4 | Task 3: MessagePublicationException and input port | Global WebExceptionHandler maps the application exception to a stable 503 response. | Do not use ControllerAdvice or format errors inside MessageHandler. |
| Task 4 | Task 1: Boot WebFlux context | Functional global error integration requires context-based tests. | Register WebFlux infrastructure in the integration test and verify the actual handler chain. |
| Task 5 | Tasks 1-4: configuration names, API shapes, error codes | README must reflect verified behavior rather than planned behavior if APIs require compile-time corrections. | Document final tested commands and exact response formats. |
| Task 1 | Own test/code/files | Context test may initialize R2DBC and Kafka lazily. | Confirm by running the test; if a real connection is attempted, isolate external auto-configuration in tests without removing runtime configuration. |
| Task 2 | Own test/code/files | Clean and internally consistent. | No change. |
| Task 3 | Own test/code/files | MockK generic `KafkaSender.send` and Kafka `RecordMetadata` constructor may differ with resolved clients. | Preserve behavior and assertions while adapting test construction to the resolved API. |
| Task 4 | Own test/code/files | The plan's low-level global handler is authoritative; test harness details may vary with Spring 7. | Adapt harness only, keeping all five fields and status/code mappings exact. |
| Task 5 | Own test/code/files | Secret scan pattern may match documented safe defaults. | Manually adjudicate matches and reject actual credentials or non-local broker addresses. |

## Task 1

- Implementer: `/root/task1_bootstrap`
- Status: DONE_WITH_CONCERNS
- Test: `ReactiveKafkaApplicationTest` passed, 1 test and 0 failures/errors.
- Review: Spec compliance PASS; Code quality APPROVED; no findings.
- Ruling: Retain the redundant Kotlin compiler flag because it is a harmless requirement from the approved plan. Test JVM agent warnings are non-blocking framework warnings.
- Task 1: complete

## Task 2

- Implementer: `/root/task2_core`
- Status: DONE
- Tests: focused service test and full suite passed; 2 tests total, 0 failures.
- Review: Spec compliance PASS; Code quality APPROVED; no findings.
- Ruling: JUnit `Assertions.assertEquals` is equivalent to the plan's unavailable `kotlin.test` assertion and requires no dependency expansion.
- Task 2: complete

## Task 3

- Implementer: `/root/task3_kafka`
- Status: DONE
- Tests: adapter/config focused tests, Kafka/context selection, and full suite passed; 6 tests total.
- Review: Spec compliance PASS; Code quality APPROVED; no findings.
- Ruling: Adapted tests to the resolved Reactor Kafka API by treating `SenderRecord` as the `ProducerRecord`; behavior and assertions remain unchanged.
- Task 3: complete

## Task 4 review loop

- Implementer: `/root/task4_web`
- Initial tests: 11 focused and 16 full-suite tests passed.
- Initial review: Spec compliance PASS; Code quality CHANGES_REQUESTED.
- Fix round 1 findings: preserve framework HTTP status semantics in the common envelope; distinguish empty request body from empty use-case result; remove obsolete Jackson 2 dependency.
- Ruling: All three findings are valid. The global format must cover framework client/protocol errors without converting them to 500. Empty publication is a server-side failure, not invalid input. Boot 4's Jackson 3 stack is authoritative.
- Fix round 1: 16 focused and 21 full-suite tests passed.
- Re-review: Spec PASS; Quality APPROVED; no residual findings.
- Task 4: complete

## Task 5

- Implementer: `/root/task5_docs_verify`
- Status: DONE
- Verification: clean test passed 21 tests; build produced executable and plain JARs; Kafka client resolved once to 4.2.1; obsolete Jackson 2 mapper stack absent.
- Review: Spec compliance PASS; Code quality APPROVED; no findings.
- Ruling: `com.fasterxml.jackson.core:jackson-annotations:2.21` is the Jackson 3 compatibility bridge selected by the Jackson 3 BOM, not the removed Jackson 2 mapper/module stack.
- Task 5: complete

## Final review loop

- Reviewer: `/root/final_review`
- Initial verdict: CHANGES_REQUIRED.
- Important findings: Reactor Kafka 1.3.23/Kafka 4.2.1 compatibility lacks real-sender evidence; JSON scalar coercion violates textual field contract; publication failure logs omit event ID and cause.
- Minor findings: document ambiguous HTTP retry outcomes; validate external producer properties and complete configuration tests; align design wording with safety invariants fixed in Kotlin rather than YAML.
- Ruling: Keep Reactor Kafka because it is an explicit project requirement, upgrade to 1.3.25, and use an embedded Kafka broker to test the exact resolved producer runtime. Document project discontinuation/compatibility gate rather than claiming upstream Boot 4 alignment.
- Ruling: All remaining findings are valid and will be fixed in one final dispatch, followed by one scoped re-review.
- Final fix: Reactor Kafka 1.3.25, embedded real-sender release-gate test, strict JSON token validation, event/cause correlation, producer property validation, and delivery-semantics documentation implemented. Agent evidence: 26 tests and build passed.
- Scoped re-review: all original Important findings resolved; three residual Minor findings remain.
- Ruling: Test teardown exception safety is non-load-bearing for the delivered runtime and the recorded normal cleanup path passed; park as a test-hardening follow-up.
- Ruling: The implementation plan is an execution artifact rather than runtime source. Its stale snippets are a documentation-maintenance follow-up; current design, README, source, and tests are authoritative.
- Ruling: The design credential sentence is wording drift only; committed values are explicitly safe local defaults and no production secret is present. Park as a documentation follow-up.
- Independent final verification: `./gradlew clean test` BUILD SUCCESSFUL; 26 tests, 0 skipped/failures/errors. `./gradlew build` BUILD SUCCESSFUL; executable and plain JARs produced. Secret/deferred-marker scan returned no matches.
- Final review task: complete with three documented non-blocking minor follow-ups.
