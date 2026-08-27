# MySQL Consumer 설정

기본 실행은 Producer 전용이며 `app.consumer.enabled`가 없거나 `false`이면 R2DBC `ConnectionFactory`와
`TransactionalOperator`를 구성하지 않는다. 따라서 MySQL 없이 애플리케이션 Context를 시작할 수 있다.

Consumer의 MySQL 저장 경계를 활성화하려면 다음 설정을 모두 제공해야 한다.

| Spring 속성 | 환경변수 | 설명 |
|---|---|---|
| `app.consumer.enabled` | `APP_CONSUMER_ENABLED` | `true`일 때만 MySQL R2DBC 구성과 Consumer 저장 Bean을 활성화한다. |
| `app.consumer.transactional-id` | `KAFKA_TRANSACTIONAL_ID` | Consumer 인스턴스별로 고유해야 하는 필수 Kafka transactional ID |
| `app.mysql.url` | `APP_MYSQL_URL` | `r2dbc:mysql://host:port/database` 형식의 필수 R2DBC URL |
| `app.mysql.username` | `APP_MYSQL_USERNAME` | 필수 MySQL 사용자 이름 |
| `app.mysql.password` | `APP_MYSQL_PASSWORD` | 필수 MySQL 비밀번호 |

예시:

```bash
export APP_CONSUMER_ENABLED=true
export KAFKA_TRANSACTIONAL_ID=reactive-kafka-persist-$(hostname)-1
export APP_MYSQL_URL=r2dbc:mysql://localhost:3306/reactive_kafka
export APP_MYSQL_USERNAME=reactive_kafka
export APP_MYSQL_PASSWORD=reactive_kafka
```

Flyway와 JDBC 기반 자동 마이그레이션은 사용하지 않는다. Consumer를 시작하기 전에 프로젝트 루트에서 다음 명령으로
[`docs/sql/mysql-schema.sql`](sql/mysql-schema.sql)을 수동 적용한다.

```bash
mysql -h localhost -P 3306 -u reactive_kafka -p reactive_kafka < docs/sql/mysql-schema.sql
```

런타임 Insert/조회와 원본 Message+Outbox Transaction은 R2DBC만 사용한다. R2DBC 연결의 session 시간대는 UTC로
고정하며 애플리케이션이 저장하는 `occurredAt`과 `savedAt`은 MySQL `TIMESTAMP(6)` 정밀도에 맞춰 UTC microsecond로
정규화한다.

현재 `application.yaml`의 주석 처리된 `spring.r2dbc` 블록은 이 구성에 사용하지 않는다. MySQL 저장 구성은
`app.mysql` 속성으로만 제공한다. Consumer는 Kafka 레코드를 받은 뒤 원본 Message+Outbox를 저장하고, 직접 결과 발행과
입력 offset을 별도의 Kafka 트랜잭션으로 확정한다. Outbox Background Publisher는 별도 후속 작업이다.
