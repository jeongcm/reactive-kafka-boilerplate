# Kafka Go 종단 간 메시지 처리 구현 계획

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Confluent Go 기반 HTTP Producer, MySQL 저장 Consumer, Kafka 트랜잭션 저장 결과 발행 및 Outbox Publisher를 `/Users/macbong/workspace/kafka-go`에 구현한다.

**Architecture:** Domain과 Application은 Kafka·MySQL을 모르는 순수 Go 코드로 유지하고, HTTP·Confluent Kafka·MySQL을 `internal/adapter` 아래의 Adapter로 둔다. MySQL 트랜잭션은 원본 메시지와 Outbox를 함께 저장하며, 별도의 Kafka 트랜잭션은 `db.message` 발행과 입력 Offset을 함께 Commit한다.

**Tech Stack:** Go 1.26, Gin, `confluent-kafka-go/v2`, `database/sql`, `go-sql-driver/mysql`, JSON, MySQL 8, Testcontainers Go

**Spec:** `docs/superpowers/specs/2026-08-25-kafka-go-consumer-outbox-design.md`

## 전역 제약사항

- Kafka Client는 `github.com/confluentinc/confluent-kafka-go/v2/kafka`만 사용한다.
- HTTP Adapter는 Gin을 사용하고, MySQL Adapter는 GORM 없이 `database/sql`을 사용한다.
- Avro와 Schema Registry는 이번 범위에서 제외하고 JSON을 사용한다.
- 입력 Topic은 `reactive-messages`, 저장 결과 Topic은 `db.message`, Outbox Topic은 `outbox-events`다.
- MySQL 원본 메시지와 Outbox 레코드는 하나의 데이터베이스 트랜잭션으로 저장한다.
- `db.message` 발행과 입력 Offset Commit은 하나의 Kafka 트랜잭션으로 처리한다.
- 코드만으로 이유가 분명하지 않은 트랜잭션·멱등성·CGO 성능 해석에만 한국어 주석을 작성한다.
- 테스트는 사용자의 실제 Kafka 또는 MySQL에 연결하지 않는다.
- `/Users/macbong/workspace/kafka-go`는 Git 저장소로 초기화하지 않는다.

---

### 작업 1: Domain, 설정 및 HTTP Producer

**Files:**
- Delete: `/Users/macbong/workspace/kafka-go/main.go`
- Create: `/Users/macbong/workspace/kafka-go/cmd/server/main.go`
- Create: `/Users/macbong/workspace/kafka-go/internal/domain/message.go`
- Create: `/Users/macbong/workspace/kafka-go/internal/application/producer_service.go`
- Create: `/Users/macbong/workspace/kafka-go/internal/adapter/http/handler.go`
- Create: `/Users/macbong/workspace/kafka-go/internal/adapter/http/response.go`
- Create: `/Users/macbong/workspace/kafka-go/internal/adapter/kafka/producer.go`
- Create: `/Users/macbong/workspace/kafka-go/internal/config/config.go`
- Modify: `/Users/macbong/workspace/kafka-go/go.mod`
- Test: `/Users/macbong/workspace/kafka-go/internal/application/producer_service_test.go`
- Test: `/Users/macbong/workspace/kafka-go/internal/adapter/http/handler_test.go`
- Test: `/Users/macbong/workspace/kafka-go/internal/config/config_test.go`

**Interfaces:**
- Produces: `type MessagePublisher interface { Publish(context.Context, domain.MessageEvent) (domain.PublishResult, error) }`
- Produces: `func (s *ProducerService) Publish(context.Context, string, string) (domain.PublishResult, error)`
- Produces: HTTP, Kafka, MySQL 및 Outbox 설정을 포함하는 `func Load() (Config, error)`.

- [ ] **Step 1: 실패하는 Domain·Service·HTTP 테스트 작성**

`ProducerService`가 빈 Key/Payload를 거부하고 UUID와 UTC `OccurredAt`을 생성하는지 검사한다. `httptest`로 성공 시 `201`과 `eventId/topic/partition/offset`, 검증 실패 시 `400` 공통 오류, Kafka 실패 시 `503` 공통 오류를 검사한다.

- [ ] **Step 2: 실패 확인**

Run: `cd /Users/macbong/workspace/kafka-go && go test ./...`
Expected: 생성하지 않은 Domain, Service 및 Handler Symbol로 Compile FAIL.

- [ ] **Step 3: 최소 구현 작성**

다음 계약을 구현한다.

```go
type MessageEvent struct {
    EventID   uuid.UUID `json:"eventId"`
    Key       string    `json:"key"`
    Payload   string    `json:"payload"`
    OccurredAt time.Time `json:"occurredAt"`
}

type PublishResult struct {
    EventID uuid.UUID `json:"eventId"`
    Topic string `json:"topic"`
    Partition int32 `json:"partition"`
    Offset int64 `json:"offset"`
}
```

Confluent Producer의 Delivery Channel에서 해당 메시지의 `*kafka.Message`를 받아 Partition과 Offset을 반환한다. `acks=all`, `enable.idempotence=true`를 설정한다. CGO와 `librdkafka`가 성능 측정에 포함된다는 이유를 Kafka Adapter 설정 근처의 한국어 주석으로 남긴다.

- [ ] **Step 4: 단위 테스트 및 정적 검사**

Run: `cd /Users/macbong/workspace/kafka-go && go test ./... && go vet ./...`
Expected: PASS, exit 0.

### 작업 2: MySQL 원자적 저장 및 멱등 재처리

**Files:**
- Create: `/Users/macbong/workspace/kafka-go/migrations/001_create_message_and_outbox.sql`
- Create: `/Users/macbong/workspace/kafka-go/internal/domain/outbox.go`
- Create: `/Users/macbong/workspace/kafka-go/internal/application/persist_service.go`
- Create: `/Users/macbong/workspace/kafka-go/internal/adapter/mysql/transaction.go`
- Create: `/Users/macbong/workspace/kafka-go/internal/adapter/mysql/message_repository.go`
- Create: `/Users/macbong/workspace/kafka-go/internal/adapter/mysql/outbox_repository.go`
- Test: `/Users/macbong/workspace/kafka-go/internal/application/persist_service_test.go`
- Test: `/Users/macbong/workspace/kafka-go/internal/adapter/mysql/transaction_integration_test.go`

**Interfaces:**
- Consumes: 작업 1의 `domain.MessageEvent`.
- Produces: `type MessageTransaction interface { Persist(context.Context, domain.MessageEvent) (domain.PersistedMessage, error) }`
- Produces: `func (s *PersistService) Persist(context.Context, domain.MessageEvent) (domain.MessagePersistedEvent, error)`.

- [ ] **Step 1: 실패하는 저장 및 Rollback 테스트 작성**

동일 `event_id` 재처리 시 같은 `messageId`를 반환하는 단위 테스트를 작성한다. Testcontainers MySQL에서 정상 저장 시 `messages=1`, `outbox_events=1`, 두 번째 Insert 실패 시 둘 다 0, 동일 이벤트 재처리 시 둘 다 1인지 검사한다.

- [ ] **Step 2: 실패 확인**

Run: `cd /Users/macbong/workspace/kafka-go && go test ./internal/application ./internal/adapter/mysql`
Expected: 저장 Interface 및 MySQL Adapter 미정의로 FAIL.

- [ ] **Step 3: 스키마와 트랜잭션 구현**

설계 문서의 `messages`, `outbox_events` 스키마와 두 Unique Constraint를 그대로 구현한다. `sql.Tx`에서 원본과 Outbox를 Insert하고 둘 중 하나가 실패하면 Rollback한다. Duplicate Key는 기존 두 레코드의 Key, Payload, Aggregate ID가 입력과 일치하는지 검증된 경우에만 성공으로 반환한다.

- [ ] **Step 4: 저장 테스트 실행**

Run: `cd /Users/macbong/workspace/kafka-go && go test ./internal/application ./internal/adapter/mysql`
Expected: PASS. Docker가 없으면 통합 테스트만 명시적으로 Skip되고 단위 테스트는 PASS.

### 작업 3: Consume-DB-Publish-Offset Kafka 트랜잭션

**Files:**
- Create: `/Users/macbong/workspace/kafka-go/internal/adapter/kafka/consumer.go`
- Create: `/Users/macbong/workspace/kafka-go/internal/adapter/kafka/transactional_result_publisher.go`
- Create: `/Users/macbong/workspace/kafka-go/internal/application/consumer_service.go`
- Test: `/Users/macbong/workspace/kafka-go/internal/application/consumer_service_test.go`
- Test: `/Users/macbong/workspace/kafka-go/internal/adapter/kafka/transaction_integration_test.go`
- Modify: `/Users/macbong/workspace/kafka-go/cmd/server/main.go`

**Interfaces:**
- Consumes: 작업 2의 `PersistService.Persist`.
- Produces: `func (c *Consumer) Run(context.Context) error`.
- Produces: `type KafkaTransaction interface { Begin() error; PublishResult(context.Context, domain.MessagePersistedEvent) error; SendOffset(context.Context, kafka.TopicPartition, *kafka.ConsumerGroupMetadata) error; Commit(context.Context) error; Abort(context.Context) error }`.

- [ ] **Step 1: 실패·재처리 단위 테스트 작성**

DB 실패 시 Publish와 Offset Commit이 호출되지 않고 Abort되는지, DB 성공 후 Publish 실패 시 Abort되는지, 전체 성공 시 `db.message` 발행과 다음 Offset이 Commit되는지 Fake로 검사한다.

- [ ] **Step 2: 실패 확인**

Run: `cd /Users/macbong/workspace/kafka-go && go test ./internal/application ./internal/adapter/kafka`
Expected: Consumer 및 Kafka Transaction Symbol 미정의로 FAIL.

- [ ] **Step 3: Confluent EOS 흐름 구현**

Consumer는 `enable.auto.commit=false`, `isolation.level=read_committed`를 사용한다. MySQL Commit 후 `BeginTransaction` → `Produce` Delivery 확인 → `SendOffsetsToTransaction(offset+1, groupMetadata)` → `CommitTransaction` 순서로 처리한다. Abort 필요 오류는 `TxnRequiresAbort()`를 검사해 Abort하며, Offset을 별도로 Commit하지 않는다.

- [ ] **Step 4: 트랜잭션 테스트 실행**

Run: `cd /Users/macbong/workspace/kafka-go && go test ./internal/application ./internal/adapter/kafka`
Expected: PASS. Docker가 없으면 Broker 통합 테스트만 Skip.

### 작업 4: 독립적인 Outbox Publisher

**Files:**
- Create: `/Users/macbong/workspace/kafka-go/internal/application/outbox_service.go`
- Create: `/Users/macbong/workspace/kafka-go/internal/adapter/kafka/outbox_publisher.go`
- Modify: `/Users/macbong/workspace/kafka-go/internal/adapter/mysql/outbox_repository.go`
- Modify: `/Users/macbong/workspace/kafka-go/cmd/server/main.go`
- Test: `/Users/macbong/workspace/kafka-go/internal/application/outbox_service_test.go`

**Interfaces:**
- Produces: `type OutboxRepository interface { Claim(context.Context, int, time.Time) ([]domain.OutboxEvent, error); MarkPublished(context.Context, uuid.UUID, time.Time) error; MarkFailed(context.Context, uuid.UUID, string, int) error }`.
- Produces: `func (s *OutboxService) Run(context.Context) error`.

- [ ] **Step 1: 실패하는 상태 전환 테스트 작성**

Batch 순서, 성공 시 `PUBLISHED`, 일시 실패 시 재시도 횟수 증가와 `PENDING`, 한도 초과 시 `FAILED`, 발행 성공 후 상태 변경 전 중단 시 재발행 가능성을 검사한다.

- [ ] **Step 2: 실패 확인**

Run: `cd /Users/macbong/workspace/kafka-go && go test ./internal/application -run Outbox`
Expected: Outbox Service 미정의로 FAIL.

- [ ] **Step 3: Polling 및 상태 전환 구현**

`occurred_at` 순서로 제한된 Batch를 선점하고 `outbox-events`에 `eventId` Key로 발행한다. 오류 문자열은 1000자로 제한하고 Payload와 Credential을 포함하지 않는다. 발행 확인과 상태 변경 사이에는 중복 가능 구간이 있다는 한국어 주석을 작성한다.

- [ ] **Step 4: Outbox 테스트 실행**

Run: `cd /Users/macbong/workspace/kafka-go && go test ./internal/application -run Outbox`
Expected: PASS.

### 작업 5: 조립, 문서 및 전체 검증

**Files:**
- Modify: `/Users/macbong/workspace/kafka-go/cmd/server/main.go`
- Create: `/Users/macbong/workspace/kafka-go/README.md`
- Create: `/Users/macbong/workspace/kafka-go/.env.example`
- Test: `/Users/macbong/workspace/kafka-go/internal/config/config_test.go`

**Interfaces:**
- Consumes: 작업 1~4의 HTTP Handler, Consumer 및 Outbox Service.
- Produces: Signal 기반 Graceful Shutdown을 지원하는 실행 가능한 단일 Binary.

- [ ] **Step 1: 설정 누락과 종료 동작 테스트 보강**

필수 Kafka/MySQL 값 검증, 고유 Transactional ID Prefix와 Instance ID 조합, HTTP Server와 두 Background Loop의 Context 취소를 검사한다.

- [ ] **Step 2: 애플리케이션 조립**

`main`에서 Config → MySQL Pool → Producer → HTTP Handler → Consumer → Outbox Publisher 순서로 의존성을 조립하고, SIGINT/SIGTERM 시 Consumer, Producer, DB를 안전하게 닫는다.

- [ ] **Step 3: 한국어 README 작성**

아키텍처, 이벤트 ID 의미, 환경변수, 실행 방법, MySQL/Kafka 트랜잭션 경계, Outbox 중복 가능성, 테스트 명령 및 Confluent Go의 CGO/`librdkafka` 성능 해석 변수를 설명한다.

- [ ] **Step 4: 전체 검증**

Run: `cd /Users/macbong/workspace/kafka-go && gofmt -w cmd internal && go test ./... && go vet ./... && go build ./...`
Expected: 모든 명령 exit 0.
