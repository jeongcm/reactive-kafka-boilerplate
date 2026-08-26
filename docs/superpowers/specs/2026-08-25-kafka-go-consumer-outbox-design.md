# Go 및 Reactive Kafka Consumer Outbox 성능 비교 설계

## 목표

동일한 기능을 제공하는 Go와 Kotlin 기반 HTTP-Kafka Producer 및 MySQL 저장 Consumer를 구현한다. 두 구현 모두 `db.message` 저장 결과 이벤트의 트랜잭션 발행과 독립적인 `outbox-events` 발행기를 포함하며, 동일한 전달 보장 조건에서 종단 간 비동기 처리 성능을 비교할 수 있어야 한다.

## 범위

### 포함 항목

- `/Users/macbong/workspace/kafka-go`의 Go HTTP Producer 및 Consumer
- Go와 Kotlin에서 동일한 `POST /api/v1/messages` 계약
- 안정적인 `eventId`를 포함하는 공통 JSON 이벤트 구조
- Spring Boot 4.1.0에서 3.5.16으로 변경
- Spring Boot 3.5에 필요한 Jackson 3에서 Jackson 2로의 변경
- Reactor Kafka 및 Confluent Go 입력 Consumer
- Kotlin의 R2DBC MySQL 저장과 Go의 `database/sql` MySQL 저장
- 원본 메시지와 Outbox 레코드의 원자적 저장
- 원본 데이터와 Outbox의 원본 이벤트 ID에 대한 고유 제약조건
- `db.message` 발행과 입력 Offset Commit을 묶는 Kafka 트랜잭션
- `outbox-events`로 발행하는 독립적인 Polling Outbox Publisher
- 데이터베이스 마이그레이션
- 트랜잭션과 멱등성 판단처럼 이유가 명확하지 않은 코드에 대한 한국어 주석
- 단위, 통합, 트랜잭션 및 호환성 테스트
- HTTP 요청부터 `db.message` 발행까지 측정하는 반복 가능한 종단 간 벤치마크
- 두 프로젝트의 한국어 README

### 제외 항목

- Avro 및 Schema Registry
- XA 등의 분산 트랜잭션 조정자
- `db.message` 또는 `outbox-events`의 후속 Consumer
- 인증, 인가 및 배포 자동화
- `kafka-go`의 Git 초기화, 브랜치 또는 Remote 생성

## 전달 보장

MySQL과 Kafka는 하나의 네이티브 원자적 트랜잭션에 함께 참여할 수 없다. 따라서 다음 두 보장을 조합한다.

1. 원본 메시지와 Outbox 발행 의도는 하나의 MySQL 트랜잭션으로 원자적으로 저장한다.
2. `db.message` 발행과 소비한 입력 Offset은 하나의 Kafka 트랜잭션으로 원자적으로 반영한다.

MySQL 처리가 실패하면 두 데이터베이스 쓰기가 모두 Rollback되고 Kafka 트랜잭션도 Abort되므로 입력 Offset은 Commit되지 않는다. MySQL Commit 후 Kafka 트랜잭션이 실패하면 Kafka가 입력 메시지를 다시 전달한다. 고유 제약조건을 이용해 반복된 데이터베이스 처리를 멱등하게 완료한 뒤, 저장 결과 이벤트와 Offset을 다시 Commit한다.

이 방식은 MySQL 저장에 대해 사실상 한 번 처리(effectively-once)를 제공한다. 또한 `isolation.level=read_committed`로 설정한 Kafka Consumer에는 consume-transform-produce 구간의 정확히 한 번 처리(exactly-once)를 제공한다.

Outbox Publisher에는 Kafka 발행 확인과 데이터베이스 상태 변경 사이에 제거할 수 없는 간격이 존재한다. 이 사이에 애플리케이션이 중단되면 같은 Outbox 이벤트가 다시 발행될 수 있으므로, 후속 Consumer는 `eventId`로 중복을 제거해야 한다.

## 공통 이벤트 계약

### 입력 이벤트: `MessageEvent`

기본 Topic: `reactive-messages`

```json
{
  "eventId": "b53647ea-8ed2-4d83-a72a-314bb8851f37",
  "key": "customer-1",
  "payload": "hello kafka",
  "occurredAt": "2026-08-25T00:00:00Z"
}
```

모든 필드는 필수다. `eventId`는 UUID여야 하고, `key`와 `payload`는 공백이 아닌 문자열이어야 하며, `occurredAt`은 ISO-8601 UTC 시각이어야 한다.

### 저장 결과 이벤트: `MessagePersistedEvent`

기본 Topic: `db.message`

```json
{
  "eventId": "5ef93d09-a8df-4ff6-994d-81b77d8e781e",
  "sourceEventId": "b53647ea-8ed2-4d83-a72a-314bb8851f37",
  "messageId": "98784f43-3758-48bd-84e4-88b97239c882",
  "key": "customer-1",
  "payload": "hello kafka",
  "savedAt": "2026-08-25T00:00:01Z"
}
```

`eventId`는 현재 저장 결과 이벤트의 고유 ID다. `sourceEventId`는 이 이벤트를 발생시킨 입력 이벤트를 가리키며, `messageId`는 MySQL에 저장된 원본 데이터의 ID다.

### Outbox 이벤트: `OutboxEvent`

기본 Topic: `outbox-events`

```json
{
  "eventId": "a42ac099-30fe-4781-b38c-a8442f9f18ca",
  "sourceEventId": "b53647ea-8ed2-4d83-a72a-314bb8851f37",
  "eventType": "MESSAGE_SAVED",
  "aggregateType": "MESSAGE",
  "aggregateId": "98784f43-3758-48bd-84e4-88b97239c882",
  "payload": "{...}",
  "occurredAt": "2026-08-25T00:00:01Z"
}
```

## Go 애플리케이션

### 패키지 구조

```text
kafka-go
├── cmd/server/main.go
├── internal/domain/message.go
├── internal/application
│   ├── producer_service.go
│   ├── persist_service.go
│   └── outbox_service.go
├── internal/adapter/http
│   ├── handler.go
│   └── response.go
├── internal/adapter/kafka
│   ├── producer.go
│   ├── consumer.go
│   ├── transactional_result_publisher.go
│   └── outbox_publisher.go
├── internal/adapter/mysql
│   ├── message_repository.go
│   ├── outbox_repository.go
│   └── transaction.go
├── internal/config/config.go
├── migrations/001_create_message_and_outbox.sql
├── go.mod
└── README.md
```

### 동작

- HTTP Adapter에는 Gin을 사용한다. Gin Handler는 Application Port만 호출하며 Kafka나 MySQL 구현에 직접 의존하지 않는다.
- Kafka 생산, 소비 및 트랜잭션에는 `github.com/confluentinc/confluent-kafka-go/v2/kafka`를 사용한다.
- Confluent Go는 고수준 API로 `BeginTransaction`, `SendOffsetsToTransaction`, `CommitTransaction`을 제공하므로 저장 결과 이벤트 발행과 소비 Offset을 하나의 Kafka 트랜잭션에 포함할 수 있다.
- 이 클라이언트는 CGO를 통해 네이티브 `librdkafka`를 사용한다. README의 벤치마크 해석 부분과 설정 코드의 간결한 한국어 주석에 Go 측 측정 결과가 `librdkafka`의 동작을 포함하며, 순수한 Go 코드와 JVM의 비교가 아니라는 점을 명시한다.
- Application Service에서 UUID와 UTC 시각을 생성한다.
- `MessageEvent`를 JSON으로 직렬화한다.
- 요청의 Key를 Kafka Record Key로 설정한다.
- 요청된 모든 Replica의 확인을 요구하고 멱등 Producer 안전 조건을 적용한다.
- Confluent Delivery Report에서 Broker 확인이 성공한 경우에만 `201 Created`를 반환한다.
- Kotlin과 동일하게 `eventId`, `topic`, `partition`, `offset`을 응답한다. 각 요청을 Delivery Report와 연관 짓고, 발행이 실패하거나 결과가 없는 경우 임의의 Metadata를 생성하지 않는다.
- 안정적인 공통 JSON 오류 응답 형식을 사용한다.
- Kafka 없이 HTTP와 Application 동작을 테스트할 수 있도록 Publisher Interface를 통한 의존성 주입을 사용한다.

### Go Consumer 처리 흐름

1. 자동 Offset Commit을 끄고 `reactive-messages`에서 `read_committed` 메시지만 소비한다.
2. `MessageEvent`를 역직렬화하고 검증한다.
3. 하나의 MySQL 트랜잭션에서 원본 메시지와 Outbox 레코드를 저장한다.
4. 고유 제약조건 위반이 발생하면 기존 데이터를 검증한 후 이미 저장된 성공으로 처리한다.
5. MySQL Commit 후 Kafka 트랜잭션을 시작하고 `MessagePersistedEvent`를 `db.message`로 발행한다.
6. 다음에 소비할 Offset과 현재 Consumer Group Metadata를 `SendOffsetsToTransaction`에 전달한다.
7. `CommitTransaction`을 호출한다. Kafka 오류가 Abort를 요구하면 `AbortTransaction`을 호출하고 입력 메시지가 다시 전달되도록 한다.

Go 애플리케이션도 Kotlin과 동일한 상태, 재시도 한도, 정렬 순서 및 적어도 한 번 처리(at-least-once) 중복 가능 구간을 가진 독립적인 Polling Outbox Publisher를 실행한다.

## Kotlin Producer 변경

- Spring Boot를 3.5.16으로 변경한다.
- Spring Boot 3.5가 관리하는 Jackson 2 Module과 `com.fasterxml.jackson` Import를 사용한다.
- 현재의 단순 문자열 Kafka Value를 JSON으로 직렬화한 `MessageEvent`로 변경한다.
- Kafka Value에 `eventId`, `key`, `payload`, `occurredAt`을 포함한다.
- `acks=all`, Producer 멱등성, 안전한 오류 응답 및 실제 Embedded Broker 호환성 테스트를 유지한다.
- 선택한 Spring Boot 3.5 의존성 구성에 맞춰 런타임 호환성 문서와 의존성 검증을 수정한다.

## Kotlin Consumer 처리 흐름

### 구성요소

```text
adapter/input/kafka
└── ReactiveMessageConsumer

application/port/input
└── PersistConsumedMessageUseCase

application/port/output
├── MessageStore
├── OutboxStore
└── PersistedEventPublisher

application/service
└── PersistConsumedMessageService

adapter/output/r2dbc
├── R2dbcMessageStore
├── R2dbcOutboxStore
└── R2dbcConsumedMessageTransaction

adapter/output/kafka
└── TransactionalPersistedEventPublisher
```

### 처리 순서

1. `ReactiveMessageConsumer`가 Reactor Kafka의 트랜잭션 수신 기능을 사용해 입력 Batch를 받는다.
2. `MessageEvent`를 역직렬화하고 검증한다.
3. 하나의 `TransactionalOperator` 안에서 원본 메시지와 Outbox 레코드를 저장한다.
4. `source_event_id` 중복이 발생하면 치명적 오류로 처리하지 않고 기존 데이터를 검증한 뒤 이미 처리된 성공으로 판단한다.
5. 데이터베이스 트랜잭션이 끝나면 `MessagePersistedEvent`를 생성한다.
6. 현재 Kafka 트랜잭션 안에서 저장 결과를 `db.message`로 발행한다.
7. Kafka 트랜잭션을 Commit하여 출력 메시지를 공개하고 입력 Offset을 원자적으로 반영한다.
8. 데이터베이스 또는 저장 결과 발행 오류가 발생하면 Kafka 트랜잭션을 Abort하고 입력 Offset을 Commit하지 않는다.

Kafka 트랜잭션의 출력 메시지를 소비하는 Consumer는 `isolation.level=read_committed`를 사용해야 한다.

## 데이터베이스 스키마

### `messages`

```sql
CREATE TABLE messages (
    id CHAR(36) NOT NULL,
    event_id CHAR(36) NOT NULL,
    message_key VARCHAR(255) NOT NULL,
    payload TEXT NOT NULL,
    occurred_at TIMESTAMP(6) NOT NULL,
    saved_at TIMESTAMP(6) NOT NULL,
    PRIMARY KEY (id),
    UNIQUE KEY uk_messages_event_id (event_id)
);
```

### `outbox_events`

```sql
CREATE TABLE outbox_events (
    id CHAR(36) NOT NULL,
    event_id CHAR(36) NOT NULL,
    source_event_id CHAR(36) NOT NULL,
    event_type VARCHAR(100) NOT NULL,
    aggregate_type VARCHAR(100) NOT NULL,
    aggregate_id CHAR(36) NOT NULL,
    payload JSON NOT NULL,
    status VARCHAR(20) NOT NULL,
    retry_count INT NOT NULL DEFAULT 0,
    occurred_at TIMESTAMP(6) NOT NULL,
    published_at TIMESTAMP(6) NULL,
    last_error VARCHAR(1000) NULL,
    PRIMARY KEY (id),
    UNIQUE KEY uk_outbox_event_id (event_id),
    UNIQUE KEY uk_outbox_source_event_id (source_event_id),
    KEY idx_outbox_status_occurred (status, occurred_at)
);
```

Flyway와 JDBC 기반 자동 마이그레이션은 사용하지 않는다. Consumer를 시작하기 전에 프로젝트 루트에서 `mysql -h localhost -P 3306 -u reactive_kafka -p reactive_kafka < docs/sql/mysql-schema.sql` 명령으로 스키마를 수동 적용한다. 런타임 데이터 접근과 원본 Message+Outbox 트랜잭션은 R2DBC MySQL 드라이버만 사용한다.

## Outbox Publisher

### 처리 과정

1. `PENDING` 레코드를 `occurred_at` 순서로 제한된 Batch만큼 조회한다.
2. 여러 애플리케이션 인스턴스가 같은 레코드를 동시에 발행하지 않도록 레코드를 선점한다. Lease 시각을 포함한 `PENDING`에서 `PROCESSING`으로의 원자적 상태 변경이나 R2DBC에 적합한 MySQL Lock을 사용한다.
3. 각 `OutboxEvent`를 JSON으로 직렬화하고 `eventId`를 Kafka Key로 사용하여 `outbox-events`에 발행한다.
4. Broker 확인을 받으면 레코드를 `PUBLISHED`로 변경하고 `published_at`을 기록한다.
5. 실패하면 `retry_count`를 증가시키고 민감정보를 제거한 `last_error`를 기록한 뒤, 설정된 재시도 한도까지 레코드를 `PENDING`으로 되돌린다.
6. 재시도 한도를 초과한 레코드는 운영자가 확인할 수 있도록 `FAILED`로 변경한다.

Go와 Kotlin의 Outbox Relay는 유한 횟수로 재시도한다. Kafka 발행 확인과 DB 상태 변경 사이에서는 중복이 발생할 수 있으므로 후속 Consumer는 이벤트 ID로 중복을 제거해야 한다. 재시도 한도를 초과한 `FAILED` 이벤트는 운영자가 재처리해야 하므로 모든 이벤트의 최소 1회 전달을 자동으로 보장하지 않는다.

## 설정

기본값:

```text
KAFKA_INPUT_TOPIC=reactive-messages
KAFKA_PERSISTED_TOPIC=db.message
KAFKA_OUTBOX_TOPIC=outbox-events
KAFKA_CONSUMER_GROUP=reactive-kafka-mysql-writer
KAFKA_TRANSACTIONAL_ID_PREFIX=reactive-kafka-persist-
OUTBOX_POLL_INTERVAL=1s
OUTBOX_BATCH_SIZE=100
OUTBOX_MAX_RETRIES=10
```

Kafka Transactional ID는 실행 중인 인스턴스마다 고유해야 한다. 분리된 벤치마크 실행에서는 각 구현에 서로 다른 Consumer Group과 Transactional ID Prefix를 사용하고, Prefix 뒤에 인스턴스 식별자를 추가한다.

## 오류 처리

- 잘못된 입력 이벤트를 무한히 재시도하지 않는다. 안전한 실패 사유를 기록한 후 설정 가능한 Dead Letter Topic으로 전달하거나, DLT가 명시적으로 꺼져 있다면 Consumer를 중단한다.
- 일시적인 MySQL 및 Kafka 오류가 발생하면 처리를 Abort하고 제한된 지수 Backoff로 재시도한다.
- 두 원본 ID의 고유 제약조건 위반은 기존 레코드가 입력 이벤트와 일치하는지 조회하여 검증한 경우에만 멱등 재처리로 판단한다.
- Log에는 원본 이벤트 ID, Topic, Partition 및 Offset을 기록하지만 Payload나 인증정보는 기록하지 않는다.
- HTTP 응답은 기존 공통 오류 계약을 유지한다.

기본 Dead Letter Topic: `reactive-messages.DLT`

## 한국어 주석

코드만으로 이유를 알기 어려운 다음 위치에 한국어 주석을 작성한다.

- 고유 제약조건 위반을 성공으로 처리하는 이유
- Kafka 트랜잭션 Commit 전에 데이터베이스 트랜잭션을 끝내는 이유
- `db.message`와 입력 Offset을 같은 Kafka 트랜잭션에 포함하는 이유
- Outbox Publisher가 중복 이벤트를 전달할 수 있는 이유
- 후속 Consumer에 `read_committed`와 이벤트 ID 기반 중복 제거가 필요한 이유
- Go 측 성능 결과에 CGO와 `librdkafka` 동작이 포함되는 이유

단순 문법을 설명하거나 모든 코드 줄에 주석을 붙이지 않는다.

## 테스트

### Go

- Application Service의 이벤트 생성 및 검증
- `httptest`를 이용한 HTTP 성공 및 오류 계약
- 주입된 추상화를 이용한 Kafka Producer Mapping 및 Delivery Report 연관관계
- 원본 메시지와 Outbox의 원자적 저장을 검증하는 MySQL Testcontainers 통합 테스트
- Rollback 및 검증된 중복 재처리 테스트
- `db.message`와 소비 Offset이 함께 Commit 또는 Abort되는지 검증하는 Kafka 트랜잭션 통합 테스트
- Outbox 성공, 재시도 및 중복 가능 구간 테스트
- 설정 검증
- `go test ./...`, `go vet ./...`, `go build ./...`

### Kotlin

- Spring Boot 3.5 Context 및 의존성 호환성
- Producer 이벤트 직렬화 및 Embedded Kafka 발행
- 두 레코드가 하나의 트랜잭션으로 저장되는지 확인하는 MySQL Testcontainers 통합 테스트
- 두 저장 작업 중 하나라도 실패할 때의 Rollback
- 중복 재처리 동작
- `db.message`와 입력 Offset의 동작을 검증하는 Embedded Kafka 트랜잭션 테스트
- `read_committed` 가시성 테스트
- Outbox 성공, 재시도, 중복 가능 구간 및 상태 전환 테스트
- 전체 Gradle Build

테스트는 사용자의 집에 설치된 Kafka 또는 MySQL에 연결하지 않는다.

## 성능 비교

주요 비교 대상은 다음의 전체 비동기 처리 경로다.

```text
HTTP 요청 수락 -> reactive-messages -> Consumer -> MySQL 원본 메시지 및 Outbox Commit -> db.message 공개
```

Go와 Kotlin을 각각 실행하고 동일한 Kafka 및 MySQL 버전을 사용한다. Topic Partition 수, Replication Factor, Payload 분포, Producer Acknowledgement, Consumer Batch 크기, 트랜잭션 Batch 크기, 데이터베이스 스키마와 Index, Connection Pool 제한, 재시도 정책 및 Host 자원 제한을 동일하게 맞춘다. 측정 전 충분히 예열하고 고정된 시간의 테스트를 여러 번 실행한다.

처리량, HTTP p50/p95/p99 지연시간, 종단 간 p50/p95/p99 지연시간, Consumer Lag, 초당 MySQL 저장 레코드 수, CPU, 상주 메모리, Runtime GC 지표, Kafka 트랜잭션 Abort 및 재시도 횟수, 중복 및 재처리 횟수를 기록한다.

성능 보고서에는 Go가 Gin, Goroutine 및 `database/sql` Connection Pool과 CGO 기반 네이티브 `librdkafka`를 사용하고, Kotlin은 WebFlux, R2DBC 및 Java Kafka Client 기반 Reactor Kafka를 사용한다는 점을 명시한다. 따라서 이 결과는 동일한 Non-blocking I/O 모델이나 언어 Runtime만 따로 비교하는 것이 아니라, 동일한 전달 보장을 제공하는 실제 배포 가능한 애플리케이션 Stack을 비교한다.

## 문서화 및 저장소 처리

- 두 README를 한국어로 작성하고 아키텍처, 환경변수, 로컬 실행 방법, 전달 보장, 장애 가능 구간 및 테스트 명령을 설명한다.
- 사용자가 수정한 `application.yaml`을 명시적인 요청 없이 되돌리지 않는다. 새로운 설정은 기존 변경을 보존하면서 추가한다.
- `kafka-go`에서 Git을 초기화하거나 브랜치 및 Remote를 생성하지 않는다.
- 모든 테스트와 검토를 통과한 후에만 `reactive-kafka` 변경을 Commit하며, 명시적인 요청 없이는 Push하지 않는다.
