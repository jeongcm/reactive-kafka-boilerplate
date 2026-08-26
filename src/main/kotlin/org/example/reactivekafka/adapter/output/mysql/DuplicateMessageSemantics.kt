package org.example.reactivekafka.adapter.output.mysql

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.readValue
import org.example.reactivekafka.domain.message.MessageEvent
import org.example.reactivekafka.domain.message.MessagePersistedEvent
import org.example.reactivekafka.domain.message.OutboxEvent
import org.example.reactivekafka.domain.message.PersistedMessage
import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.UUID

/**
 * 동일한 원본 이벤트 ID로 재시도된 저장 요청이 이전 결과와 의미적으로 같은지 판별하는 MySQL 어댑터 규칙이다.
 * 단순한 고유 키 충돌만으로는 멱등 성공을 인정하지 않고, messages 행·Outbox 행·직렬화된 이벤트의 불변값을 함께 확인한다.
 */
internal object DuplicateMessageSemantics {
    private const val MESSAGE_SAVED = "MESSAGE_SAVED"
    private const val MESSAGE = "MESSAGE"
    private val nilUuid = UUID(0, 0)

    /**
     * 원본 입력과 기존 messages/Outbox 기록이 같은 처리 결과를 뜻하는지 비교한다.
     * MySQL의 마이크로초 정밀도를 정규화해 시간 표현 차이로 재시도가 충돌하지 않게 한다.
     */
    fun matches(
        incoming: MessageEvent,
        persisted: PersistedMessage,
        outbox: OutboxEvent,
        objectMapper: ObjectMapper,
    ): Boolean {
        if (persisted.sourceEventId != incoming.eventId ||
            persisted.key != incoming.key ||
            persisted.payload != incoming.payload ||
            normalizeMysqlTimestamp(persisted.occurredAt) != normalizeMysqlTimestamp(incoming.occurredAt)
        ) {
            return false
        }

        if (persisted.messageId == nilUuid || persisted.messageId == incoming.eventId ||
            outbox.id == nilUuid || outbox.eventId == nilUuid ||
            setOf(outbox.id, outbox.eventId, incoming.eventId, persisted.messageId).size != 4 ||
            outbox.sourceEventId != incoming.eventId || outbox.eventType != MESSAGE_SAVED ||
            outbox.aggregateType != MESSAGE || outbox.aggregateId != persisted.messageId ||
            normalizeMysqlTimestamp(outbox.occurredAt) != normalizeMysqlTimestamp(persisted.savedAt)
        ) {
            return false
        }

        val payload = runCatching {
            objectMapper.readValue<MessagePersistedEvent>(outbox.payload)
        }.getOrNull() ?: return false

        return payload.eventId == outbox.eventId &&
            payload.sourceEventId == incoming.eventId &&
            payload.messageId == persisted.messageId &&
            payload.key == incoming.key &&
            payload.payload == incoming.payload &&
            normalizeMysqlTimestamp(payload.savedAt) == normalizeMysqlTimestamp(persisted.savedAt)
    }
}

/** MySQL DATETIME의 마이크로초 정밀도에 맞춰 비교·저장 시각을 정규화한다. */
internal fun normalizeMysqlTimestamp(value: Instant): Instant = value.truncatedTo(ChronoUnit.MICROS)
