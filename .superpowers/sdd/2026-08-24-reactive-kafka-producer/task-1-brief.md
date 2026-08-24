# Task 1 Brief: Spring Boot Bootstrap and External Configuration

Read the approved spec at `docs/superpowers/specs/2026-08-24-reactive-kafka-producer-design.md` for binding architecture context. Implement only Task 1 from `docs/superpowers/plans/2026-08-24-reactive-kafka-producer.md`.

Required files:

- Modify `build.gradle.kts` with Spring Boot 4.1.0, dependency management 1.1.7, Kotlin JVM/Spring 2.4.0, WebFlux, Spring Data R2DBC, Jackson Kotlin, Kotlin reflect, Reactor Kafka 1.3.23, Asyncer R2DBC MySQL runtime, Spring Boot test, Reactor Test, and MockK 1.14.0.
- Replace `src/main/kotlin/Main.kt` with `org.example.reactivekafka.ReactiveKafkaApplication` and `main` using `runApplication`.
- Create `src/main/resources/application.yaml` with environment-driven `SERVER_PORT`, `R2DBC_URL`, `R2DBC_USERNAME`, `R2DBC_PASSWORD`, `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC`, and `KAFKA_CLIENT_ID`, using the exact safe defaults in the plan.
- Create and run `ReactiveKafkaApplicationTest` as specified in Task 1.

Constraints:

- Do not implement domain, ports, adapters, handlers, routes, or README yet.
- Do not connect to an actual Kafka broker or MySQL server.
- The directory is not a Git repository; do not initialize Git and do not commit.
- Do not spawn subagents.
- Use apply_patch for file edits.
- Run the focused test and report exact results.

If the planned dependency versions fail to resolve or compile, diagnose the actual compatibility issue and make the smallest verified correction. Record any deviation and evidence in the report.

Write a complete report to `.superpowers/sdd/2026-08-24-reactive-kafka-producer/task-1-report.md` containing: status (`DONE`, `DONE_WITH_CONCERNS`, `NEEDS_CONTEXT`, or `BLOCKED`), files changed, commands run with results, deviations/rulings needed, and self-review findings. Return only status, a one-line test summary, and concerns.
