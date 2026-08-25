# Reactive Kafka Consumer Outbox 구현 계획

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Spring Boot 3.5.16 기반 Kotlin 애플리케이션을 Go와 같은 JSON Producer, R2DBC MySQL Consumer, Kafka EOS 저장 결과 발행 및 유한 재시도 Outbox Publisher로 확장한다.

**Architecture:** 기존 Hexagonal 경계를 유지하고 Web/Gin 차이를 제외한 이벤트·Topic·DB Schema·전달 보장 계약을 Go와 맞춘다. 원본+Outbox는 R2DBC MySQL 트랜잭션, `db.message`+입력 Offset은 Reactor Kafka 트랜잭션으로 처리한다.

**Tech Stack:** Kotlin, Java 21, Spring Boot 3.5.16, WebFlux, Reactor Kafka 1.3.x, R2DBC MySQL, Flyway, MySQL 8, Testcontainers

**Spec:** `docs/superpowers/specs/2026-08-25-kafka-go-consumer-outbox-design.md`

## 전역 제약사항

- Spring Boot는 정확히 3.5.16을 사용한다.
- Jackson은 `com.fasterxml.jackson` 기반 Jackson 2를 사용한다.
- Topic은 `reactive-messages`, `db.message`, `outbox-events`, 기본 DLT `reactive-messages.DLT`다.
- 원본 메시지와 Outbox는 하나의 R2DBC 트랜잭션으로 저장한다.
- `db.message`와 입력 Offset은 하나의 Reactor Kafka 트랜잭션으로 Commit한다.
- Outbox는 유한 재시도 후 `FAILED`가 가능하며 자동 최소 1회 전달을 주장하지 않는다.
- 사용자가 주석 처리한 `spring.r2dbc` 블록은 그대로 보존하고, Consumer 활성화 시 별도 `app.mysql` 환경변수로 ConnectionFactory를 구성한다.
- 테스트는 실제 사용자 Kafka/MySQL에 연결하지 않는다.
- 이유가 분명하지 않은 트랜잭션·멱등성 결정에만 한국어 주석을 작성한다.

---

### 작업 1: Spring Boot 3.5.16 및 공통 Producer 이벤트 계약

**Files:** `build.gradle.kts`, Producer Domain/Service/Adapter/Configuration, 기존 테스트, `application.yaml`

**Produces:** `MessageEvent(eventId,key,payload,occurredAt)` JSON을 `reactive-messages`에 발행하는 기존 HTTP API.

- [ ] Boot 3.5.16/Jackson 2 전환 실패 테스트와 의존성 검증을 먼저 작성한다.
- [ ] `Message`에 UTC `occurredAt`을 추가하고 Kafka Value를 raw payload에서 `MessageEvent` JSON으로 변경하는 실패 테스트를 작성한다.
- [ ] `./gradlew test`의 Red를 확인한다.
- [ ] Boot/Jackson Import·직렬화·설정을 최소 변경해 Green으로 만든다.
- [ ] Embedded Kafka에서 실제 JSON envelope와 Key를 검증한다.
- [ ] `./gradlew clean test`를 통과시킨다.

### 작업 2: R2DBC 원본+Outbox 원자 저장과 멱등성

**Files:** Domain persisted/outbox types, Application Port/Service, R2DBC Adapter, MySQL Configuration, Flyway migration, Testcontainers tests

**Produces:** `PersistConsumedMessageUseCase.persist(MessageEvent): Mono<MessagePersistedEvent>`.

- [ ] Message/Outbox ID 관계와 `occurredAt` UTC microsecond 멱등 비교 단위 테스트를 작성한다.
- [ ] MySQL Testcontainers에서 정상 원자 저장, 한 Insert 실패 Rollback, 동일 입력 성공, key/payload/occurredAt 충돌 테스트를 작성한다.
- [ ] 설계 스키마에 lease/claim token을 포함한 Flyway Migration을 작성한다.
- [ ] `TransactionalOperator` 안에서 두 Insert를 수행하고 duplicate 시 전체 의미를 검증한다.
- [ ] Consumer disabled 기본값에서는 DB 없이 Producer Application Context가 시작되는지 유지한다.
- [ ] 단위 테스트와 Docker 통합 Gate를 실행한다. Docker 부재만 명시적 Skip한다.

### 작업 3: Reactor Kafka EOS Consumer, DLT 및 bounded retry

**Files:** Kafka Consumer/Transaction Configuration, Input Adapter, Persisted Publisher, DLT Publisher, tests, `application.yaml`

**Produces:** `receiveExactlyOnce` 기반 `reactive-messages → MySQL → db.message + offset` 흐름.

- [ ] DB 실패, output 실패, commit/abort, duplicate replay 단위 테스트를 먼저 작성한다.
- [ ] malformed/validation 이벤트를 DLT+Offset 하나의 Kafka 트랜잭션으로 처리하는 테스트를 작성한다.
- [ ] transient DB/Kafka 오류의 3회 100ms~2s bounded exponential backoff와 fatal/abort 분기 테스트를 작성한다.
- [ ] `KafkaReceiver.receiveExactlyOnce(transactionManager)`와 Transactional `KafkaSender`를 구성한다.
- [ ] 결과 Consumer는 `read_committed`, 자동 Commit disabled를 적용한다.
- [ ] Embedded/Testcontainers Kafka에서 commit/abort/output visibility/offset Gate를 실행한다.

### 작업 4: Fenced Outbox Publisher

**Files:** Outbox Application Service, R2DBC Repository, Kafka wire DTO/Publisher, Scheduler Configuration, tests

**Produces:** `PENDING → PROCESSING(token/lease) → PUBLISHED|PENDING|FAILED` 유한 재시도 Relay.

- [ ] claim token stale update 차단, expired lease reclaim, 순서/Batch, publish timeout<lease 테스트를 작성한다.
- [ ] `FOR UPDATE SKIP LOCKED`와 token 조건 Update를 R2DBC 트랜잭션으로 구현한다.
- [ ] 외부 JSON은 정확히 7개 계약 필드만 포함하고 payload는 문자열로 발행한다.
- [ ] 10회 실패 후 `FAILED`, 성공 확인-상태 변경 사이 중복 가능성을 테스트와 한국어 주석으로 명시한다.
- [ ] Docker MySQL과 Kafka Gate를 실행한다.

### 작업 5: Lifecycle, 한국어 README 및 비교 준비

**Files:** Application Configuration, `application.yaml`, `.env.example`, `README.md`, 전체 테스트

**Produces:** Producer-only 또는 full pipeline으로 실행 가능한 애플리케이션과 비교 조건 문서.

- [ ] Consumer/Outbox enable flag와 필수 환경변수 검증 테스트를 작성한다.
- [ ] 종료 시 Receiver/Sender/DB 작업 순서를 검증한다.
- [ ] 한국어 README에 ID 의미, 트랜잭션 경계, DLT/Retry/FAILED 운영, 실행/테스트를 설명한다.
- [ ] Go Gin+database/sql+Confluent와 Kotlin WebFlux+R2DBC+Reactor의 I/O 모델 차이를 명시한다.
- [ ] `./gradlew clean test`와 전체 Build를 실행하고 Docker Gate Skip 여부를 별도 보고한다.
