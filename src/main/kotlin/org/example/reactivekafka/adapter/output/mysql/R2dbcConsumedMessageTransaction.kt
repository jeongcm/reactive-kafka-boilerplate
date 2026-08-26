package org.example.reactivekafka.adapter.output.mysql

import com.fasterxml.jackson.databind.ObjectMapper
import io.r2dbc.spi.R2dbcException
import io.r2dbc.spi.Row
import org.example.reactivekafka.application.exception.IdempotencyConflictException
import org.example.reactivekafka.application.port.output.ConsumedMessageTransaction
import org.example.reactivekafka.domain.message.MessageEvent
import org.example.reactivekafka.domain.message.MessagePersistedEvent
import org.example.reactivekafka.domain.message.OutboxEvent
import org.example.reactivekafka.domain.message.OutboxStatus
import org.example.reactivekafka.domain.message.PersistedMessage
import org.springframework.dao.DuplicateKeyException
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.transaction.reactive.TransactionalOperator
import reactor.core.publisher.Mono
import java.time.Clock
import java.time.Instant
import java.time.LocalDateTime
import java.time.ZoneOffset
import java.util.UUID

/**
 * 소비 메시지 저장 출력 포트를 R2DBC MySQL로 구현하는 출력 어댑터다.
 *
 * messages 행과 저장 완료 Outbox 행을 하나의 반응형 데이터베이스 트랜잭션으로 기록한다. 고유 키 충돌 시에는
 * 기존 행의 전체 의미를 검증해 동등한 재전달만 성공으로 반환하고, 다른 내용이면 멱등성 충돌로 종료한다.
 */
class R2dbcConsumedMessageTransaction(
    private val databaseClient: DatabaseClient,
    private val transactionalOperator: TransactionalOperator,
    private val objectMapper: ObjectMapper,
    private val clock: Clock = Clock.systemUTC(),
    private val idGenerator: () -> UUID = UUID::randomUUID,
) : ConsumedMessageTransaction {
    /**
     * 입력 이벤트와 Outbox 레코드를 원자적으로 삽입한다.
     * 이미 존재하는 source event ID는 동등성 검증 뒤 기존 메시지를 반환하며, 불일치는 오류로 신호화한다.
     */
    override fun persist(event: MessageEvent): Mono<PersistedMessage> = Mono.defer {
        val persisted = PersistedMessage(
            messageId = idGenerator(),
            sourceEventId = event.eventId,
            key = event.key,
            payload = event.payload,
            occurredAt = normalizeMysqlTimestamp(event.occurredAt),
            savedAt = normalizeMysqlTimestamp(clock.instant()),
        )
        val outbox = newOutboxEvent(persisted)
        val insert = insertMessage(persisted)
            .then(insertOutbox(outbox))
            .thenReturn(persisted)

        transactionalOperator.transactional(insert)
            .onErrorResume(::isDuplicateKey) { duplicate ->
                findExisting(event, duplicate)
            }
    }

    private fun newOutboxEvent(persisted: PersistedMessage): OutboxEvent {
        val eventId = idGenerator()
        val payload = objectMapper.writeValueAsString(
            MessagePersistedEvent(
                eventId = eventId,
                sourceEventId = persisted.sourceEventId,
                messageId = persisted.messageId,
                key = persisted.key,
                payload = persisted.payload,
                savedAt = persisted.savedAt,
            ),
        )
        return OutboxEvent(
            id = idGenerator(),
            eventId = eventId,
            sourceEventId = persisted.sourceEventId,
            eventType = MESSAGE_SAVED,
            aggregateType = MESSAGE,
            aggregateId = persisted.messageId,
            payload = payload,
            status = OutboxStatus.PENDING,
            retryCount = 0,
            occurredAt = persisted.savedAt,
            leaseUntil = null,
            claimToken = null,
            publishedAt = null,
            lastError = null,
        )
    }

    private fun insertMessage(message: PersistedMessage): Mono<Long> = databaseClient.sql(
        """INSERT INTO messages (id, event_id, message_key, payload, occurred_at, saved_at)
            VALUES (:id, :eventId, :messageKey, :payload, :occurredAt, :savedAt)""",
    )
        .bind("id", message.messageId.toString())
        .bind("eventId", message.sourceEventId.toString())
        .bind("messageKey", message.key)
        .bind("payload", message.payload)
        .bind("occurredAt", message.occurredAt.toUtcLocalDateTime())
        .bind("savedAt", message.savedAt.toUtcLocalDateTime())
        .fetch()
        .rowsUpdated()

    private fun insertOutbox(outbox: OutboxEvent): Mono<Long> = databaseClient.sql(
        """INSERT INTO outbox_events (
                id, event_id, source_event_id, event_type, aggregate_type, aggregate_id,
                payload, status, retry_count, occurred_at
            ) VALUES (
                :id, :eventId, :sourceEventId, :eventType, :aggregateType, :aggregateId,
                :payload, :status, :retryCount, :occurredAt
            )""",
    )
        .bind("id", outbox.id.toString())
        .bind("eventId", outbox.eventId.toString())
        .bind("sourceEventId", outbox.sourceEventId.toString())
        .bind("eventType", outbox.eventType)
        .bind("aggregateType", outbox.aggregateType)
        .bind("aggregateId", outbox.aggregateId.toString())
        .bind("payload", outbox.payload)
        .bind("status", outbox.status.name)
        .bind("retryCount", outbox.retryCount)
        .bind("occurredAt", outbox.occurredAt.toUtcLocalDateTime())
        .fetch()
        .rowsUpdated()

    /** 고유 키 충돌 뒤 원본·메시지·Outbox의 불변 의미를 비교해 멱등 성공 여부를 결정한다. */
    private fun findExisting(event: MessageEvent, duplicate: Throwable): Mono<PersistedMessage> =
        Mono.zip(findMessage(event.eventId), findOutbox(event.eventId))
            .flatMap { existing ->
                val message = existing.t1
                val outbox = existing.t2

                // 중복 키만으로 성공 처리하면 같은 event ID에 다른 본문을 정상 재시도로 오인할 수 있다.
                // 따라서 원본과 Outbox의 모든 불변 의미가 같은 경우에만 멱등 성공으로 인정한다.
                if (DuplicateMessageSemantics.matches(event, message, outbox, objectMapper)) {
                    Mono.just(message)
                } else {
                    Mono.error(IdempotencyConflictException(duplicate))
                }
            }
            .switchIfEmpty(Mono.error(IdempotencyConflictException(duplicate)))

    private fun findMessage(sourceEventId: UUID): Mono<PersistedMessage> = databaseClient.sql(
        """SELECT id, event_id, message_key, payload, occurred_at, saved_at
            FROM messages WHERE event_id = :sourceEventId""",
    )
        .bind("sourceEventId", sourceEventId.toString())
        .map { row, _ ->
            PersistedMessage(
                messageId = row.uuid("id"),
                sourceEventId = row.uuid("event_id"),
                key = row.required("message_key", String::class.java),
                payload = row.required("payload", String::class.java),
                occurredAt = row.instant("occurred_at"),
                savedAt = row.instant("saved_at"),
            )
        }
        .one()

    private fun findOutbox(sourceEventId: UUID): Mono<OutboxEvent> = databaseClient.sql(
        """SELECT id, event_id, source_event_id, event_type, aggregate_type, aggregate_id,
                payload, status, retry_count, occurred_at, lease_until, claim_token,
                published_at, last_error
            FROM outbox_events WHERE source_event_id = :sourceEventId""",
    )
        .bind("sourceEventId", sourceEventId.toString())
        .map { row, _ ->
            OutboxEvent(
                id = row.uuid("id"),
                eventId = row.uuid("event_id"),
                sourceEventId = row.uuid("source_event_id"),
                eventType = row.required("event_type", String::class.java),
                aggregateType = row.required("aggregate_type", String::class.java),
                aggregateId = row.uuid("aggregate_id"),
                payload = row.required("payload", String::class.java),
                status = OutboxStatus.valueOf(row.required("status", String::class.java)),
                retryCount = row.required("retry_count", Integer::class.java).toInt(),
                occurredAt = row.instant("occurred_at"),
                leaseUntil = row.nullableInstant("lease_until"),
                claimToken = row.get("claim_token", String::class.java)?.let(UUID::fromString),
                publishedAt = row.nullableInstant("published_at"),
                lastError = row.get("last_error", String::class.java),
            )
        }
        .one()

    private fun isDuplicateKey(error: Throwable): Boolean = generateSequence(error) { it.cause }
        .any { cause ->
            cause is DuplicateKeyException ||
                cause is R2dbcException && cause.errorCode == MYSQL_DUPLICATE_KEY
        }

    /** MySQL 저장 형식과 Outbox 이벤트 종류를 고정하는 어댑터 내부 상수 집합이다. */
    private companion object {
        const val MESSAGE_SAVED = "MESSAGE_SAVED"
        const val MESSAGE = "MESSAGE"
        const val MYSQL_DUPLICATE_KEY = 1062
    }
}

private fun Instant.toUtcLocalDateTime(): LocalDateTime = LocalDateTime.ofInstant(this, ZoneOffset.UTC)

private fun Row.uuid(column: String): UUID = UUID.fromString(required(column, String::class.java))

private fun Row.instant(column: String): Instant =
    required(column, LocalDateTime::class.java).toInstant(ZoneOffset.UTC)

private fun Row.nullableInstant(column: String): Instant? =
    get(column, LocalDateTime::class.java)?.toInstant(ZoneOffset.UTC)

private fun <T : Any> Row.required(column: String, type: Class<T>): T =
    requireNotNull(get(column, type)) { "$column must not be null" }
