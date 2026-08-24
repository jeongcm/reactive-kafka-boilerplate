# Task 5 Brief: README and Full Verification

This task documents and verifies the complete Reactive Kafka producer. Work in `/Users/macbong/workspace/reactive-kafka`.

Read first:

- Spec: `/Users/macbong/workspace/reactive-kafka/docs/superpowers/specs/2026-08-24-reactive-kafka-producer-design.md`
- Task 5 plan: `/Users/macbong/workspace/reactive-kafka/docs/superpowers/plans/2026-08-24-reactive-kafka-producer.md`
- Current production/test source; document verified behavior rather than stale plan snippets.

Create `README.md` in Korean or clear bilingual technical prose. It must include:

- Project purpose and scope.
- Hexagonal Architecture package tree and dependency direction.
- Prerequisites: Java 21, reachable Kafka broker/topic, optional MySQL configuration for future work.
- Exact environment variables and defaults: `SERVER_PORT`, `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC`, `KAFKA_CLIENT_ID`, `R2DBC_URL`, `R2DBC_USERNAME`, `R2DBC_PASSWORD`.
- Explain that R2DBC connectivity is configured but unused; no repository/schema/outbox exists yet.
- Desktop Kafka example using a LAN address and note that Kafka `advertised.listeners` must be reachable from the Mac.
- `./gradlew bootRun`, `./gradlew test`, and `./gradlew build` commands.
- Exact `curl` request for `POST /api/v1/messages` and a `201` response example.
- Common error shape with all five fields and mappings for `400 INVALID_REQUEST`, `503 MESSAGE_PUBLICATION_FAILED`, and `500 INTERNAL_SERVER_ERROR`; mention safe framework HTTP status preservation.
- Producer semantics: broker ACK, `acks=all`, idempotence, and why no Kafka transaction manager is used for one independent record.
- Deferred consumer/outbox scope: consumer storage alone does not require outbox; use outbox when DB state change must arrange a subsequent event publication.

Verification requirements:

- Run `./gradlew clean test` and report test count.
- Run `./gradlew build` and verify executable jar exists in `build/libs`.
- Run dependency insight for `kafka-clients` and confirm one selected resolved version/no unresolved modules.
- Inspect runtime dependencies for both `com.fasterxml.jackson` and `tools.jackson`; confirm obsolete Jackson 2 is absent after Task 4's fix.
- Scan source/config/README for TODO/TBD, credentials, non-local hard-coded broker addresses, and ensure environment defaults are only safe documented local/example values.
- Verify README commands/JSON against actual route/config/tests.
- Make only small defects corrections proven by verification; document them.

Constraints:

- Do not connect to live Kafka/MySQL or add consumer/persistence/outbox code.
- No Git initialization/commit. Do not spawn subagents. Use apply_patch for edits.

Write report to `/Users/macbong/workspace/reactive-kafka/.superpowers/sdd/2026-08-24-reactive-kafka-producer/task-5-report.md` with status, README summary, exact commands/results, artifacts, scans, deviations, and self-review. Return only status, one-line verification summary, and concerns.
