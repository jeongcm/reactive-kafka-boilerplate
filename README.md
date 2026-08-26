# Reactive Kafka Boilerplate

메시지를 HTTP로 받아 Reactor Kafka를 통해 Kafka 레코드 한 건을 발행하는 Spring WebFlux 함수형 API입니다. Kafka 프로듀서가 브로커의 승인 메타데이터를 수신한 후에만 `201 Created`를 반환합니다. Consumer를 활성화하면 수신 메시지와 Outbox 이벤트를 MySQL에 하나의 R2DBC 트랜잭션으로 저장합니다.

## 아키텍처

```text
org.example.reactivekafka
├── domain/message
│   ├── Message.kt
│   ├── MessageEvent.kt
│   ├── MessagePersistedEvent.kt
│   └── OutboxEvent.kt
├── application
│   ├── exception
│   ├── port
│   │   ├── input
│   │   └── output
│   └── service
├── adapter
│   ├── input/web
│   │   ├── dto
│   │   ├── error
│   │   ├── handler
│   │   └── route
│   └── output
│       ├── kafka/ReactorKafkaMessagePublisher.kt
│       └── mysql/R2dbcConsumedMessageTransaction.kt
└── configuration
    ├── ApplicationConfiguration.kt
    ├── KafkaProducerConfiguration.kt
    ├── KafkaProducerProperties.kt
    ├── MysqlConfiguration.kt
    └── MysqlProperties.kt
```

Port를 중심으로 의존성이 내부를 향하도록 구성했습니다.

```text
Web adapter -> input port -> application service -> output port <- Kafka adapter
Kafka consumer -> input port -> application service -> output port <- R2DBC MySQL adapter
```

Domain과 Application 계층은 HTTP 또는 Kafka Client 타입에 의존하지 않습니다. Spring Configuration이 Adapter와 Port를 연결합니다.

## 사전 요구사항

- Java 21
- 접근 가능한 Kafka Broker와 발행 대상 Topic
- Consumer를 사용할 경우 접근 가능한 MySQL 8 이상

## 환경변수

환경별 실행 값은 `src/main/resources/application.yaml`을 통해 외부에서 주입합니다.

| 환경변수 | 기본값 | 용도 |
|---|---|---|
| `SERVER_PORT` | `8080` | HTTP 서버 포트 |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka Bootstrap Broker 주소 |
| `KAFKA_TOPIC` | `reactive-messages` | 메시지를 발행할 Topic |
| `KAFKA_CLIENT_ID` | `reactive-kafka-producer` | Kafka Producer Client ID |
| `APP_CONSUMER_ENABLED` | `false` | `true`일 때 MySQL Consumer 저장 구성을 활성화 |
| `APP_MYSQL_URL` | 없음 | `r2dbc:mysql://host:port/database` 형식의 MySQL R2DBC URL |
| `APP_MYSQL_USERNAME` | 없음 | MySQL 사용자 이름 |
| `APP_MYSQL_PASSWORD` | 없음 | MySQL 비밀번호 |

Consumer를 활성화할 때는 `APP_MYSQL_URL`, `APP_MYSQL_USERNAME`, `APP_MYSQL_PASSWORD`를 모두 지정해야 합니다. `src/main/resources/application.yaml`의 주석 처리된 `spring.r2dbc` 블록은 Consumer 구성에 사용하지 않습니다.

Kafka Bootstrap Server, Topic 및 Client ID는 빈 값일 수 없으며, 설정 바인딩 과정에서 빈 값이 발견되면 애플리케이션 시작에 실패합니다. 문자열 Serializer, `acks=all` 및 Producer Idempotence는 `KafkaProducerConfiguration`에 고정된 안전 설정이므로 환경변수로 변경할 수 없습니다.

### 로컬 네트워크의 데스크톱 Kafka 연결

동일한 로컬 네트워크의 다른 장비에서 Kafka Broker를 실행하는 경우 다음과 같이 설정할 수 있습니다.

```bash
export KAFKA_BOOTSTRAP_SERVERS=192.168.0.20:9092
export KAFKA_TOPIC=reactive-messages
./gradlew bootRun
```

Kafka는 Bootstrap 연결 이후 `advertised.listeners`에 설정된 주소를 클라이언트에 반환합니다. 해당 주소도 이 애플리케이션을 실행하는 Mac에서 접근할 수 있어야 합니다. 그렇지 않으면 최초 연결에 성공하더라도 Producer가 메시지를 전송할 때 실패할 수 있습니다.

## MySQL Consumer 스키마

Flyway와 JDBC 기반 자동 마이그레이션은 사용하지 않습니다. Consumer를 시작하기 전에 [`docs/sql/mysql-schema.sql`](docs/sql/mysql-schema.sql)을 대상 데이터베이스에 수동 적용하세요.

```bash
mysql -h localhost -P 3306 -u reactive_kafka -p reactive_kafka < docs/sql/mysql-schema.sql
```

이 스크립트는 `messages`와 `outbox_events` 테이블, 멱등성 제약 조건 및 Outbox 인덱스를 생성합니다. 런타임의 Insert, 조회 및 원본 Message+Outbox 트랜잭션은 JDBC가 아니라 R2DBC MySQL 드라이버가 담당합니다. Consumer 설정의 전체 예시는 [`docs/mysql-consumer-configuration.md`](docs/mysql-consumer-configuration.md)를 참고하세요.

## 실행 및 검증

Kafka와 대상 Topic에 접근할 수 있는 상태에서 애플리케이션을 실행합니다.

```bash
./gradlew bootRun
```

테스트 전체를 실행하거나 실행 가능한 애플리케이션을 빌드합니다.

```bash
./gradlew test
./gradlew build
```

`build`를 실행하면 `build/libs/`에 Spring Boot 실행 JAR가 생성됩니다.

## 메시지 발행

```bash
curl -i -X POST http://localhost:8080/api/v1/messages \
  -H 'Content-Type: application/json' \
  -d '{"key":"customer-1","payload":"hello kafka"}'
```

Broker 승인이 완료되면 `201 Created`와 함께 다음 형식의 응답을 반환합니다. 아래의 Event ID, Partition 및 Offset은 예시입니다.

```http
HTTP/1.1 201 Created
Content-Type: application/json

{"eventId":"7e57d004-2b97-4d48-bf87-67dc8b31af63","topic":"reactive-messages","partition":0,"offset":11}
```

`key`와 `payload`는 모두 비어 있지 않은 문자열이어야 합니다.

## 오류 응답

처리된 모든 오류는 다음의 다섯 필드로 구성된 JSON을 반환합니다.

```json
{
  "timestamp": "2026-08-24T00:00:00Z",
  "status": 400,
  "code": "INVALID_REQUEST",
  "message": "key and payload must be non-blank",
  "path": "/api/v1/messages"
}
```

Producer의 주요 오류는 다음과 같이 매핑됩니다.

| HTTP 상태 | 코드 | 의미 |
|---|---|---|
| `400 Bad Request` | `INVALID_REQUEST` | 비어 있거나, 형식이 잘못됐거나, 유효하지 않은 요청 데이터 |
| `503 Service Unavailable` | `MESSAGE_PUBLICATION_FAILED` | Kafka 발행 실패. Broker 내부 정보는 노출하지 않음 |
| `500 Internal Server Error` | `INTERNAL_SERVER_ERROR` | 예상하지 못한 서버 오류. 내부 상세 정보는 노출하지 않음 |

안전한 Framework HTTP 상태는 동일한 다섯 필드 응답에서 그대로 유지됩니다. 예를 들어 지원하지 않는 Media Type은 `415`, 일치하는 Route가 없으면 `404`를 반환하며, 안정적인 Framework 기반 코드와 메시지를 함께 제공합니다.

## Producer 전달 의미

Kafka Producer는 `acks=all`과 Idempotence를 활성화하도록 설정되어 있습니다. API 성공 응답은 Producer가 해당 레코드에 대한 Broker 승인을 수신했다는 의미이며, Topic, Partition 및 Offset을 함께 반환합니다. 이는 시스템 간 트랜잭션이 아닙니다. 각 요청이 독립적인 레코드 한 건을 전송하고 승인을 기다리므로 Kafka Transaction Manager를 사용하지 않습니다.

`201 Created`는 발행 성공을 명확하게 나타내지만, 반대 상황이 항상 발행 실패를 의미하지는 않습니다. 클라이언트 연결이 끊기거나 `201` 이외의 응답을 받은 시점에 호출자가 확인하는 발행 결과는 불확실할 수 있습니다. 별도의 HTTP 요청으로 재시도하면 새로운 Event ID가 만들어지므로 중복 레코드가 발행될 수 있습니다. Kafka Producer Idempotence는 Producer 내부의 재시도를 보호하지만 서로 다른 HTTP 요청을 중복 제거하지는 않습니다. 호출자 단위의 재전송 방지가 필요하다면 호출자가 제공하는 안정적인 Idempotency Key와 이에 대응하는 중복 제거 설계가 필요합니다.

## Reactor Kafka 런타임 호환성

이 프로젝트는 설계에 따라 Reactor Kafka 1.3.25를 유지합니다. Reactor Kafka 프로젝트는 개발이 중단됐으며, 이 프로젝트는 Spring Boot 3.5.16, Kafka Clients 3.9.2 및 Reactor Kafka 1.3.25 조합이 지속적인 Upstream 지원을 받는다고 주장하지 않습니다. `ReactorKafkaRuntimeCompatibilityTest`는 프로세스 내부에서 Spring Kafka Broker를 실행하고, 실제 설정으로 생성한 `KafkaSender`를 사용해 레코드를 발행한 뒤 Broker 승인 메타데이터를 검증합니다. 이 테스트는 현재 선택한 Producer 런타임 조합의 Release Gate입니다.

## Consumer 및 Outbox 범위

Consumer는 수신한 Kafka 메시지와 Outbox 레코드를 동일한 R2DBC Transaction에서 Commit합니다. Outbox를 실제로 발행하는 Background Publisher와 Kafka Consumer 실행 흐름은 후속 작업 범위입니다.
