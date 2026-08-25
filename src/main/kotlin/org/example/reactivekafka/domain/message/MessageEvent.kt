package org.example.reactivekafka.domain.message

import java.time.Instant
import java.util.UUID

data class MessageEvent(
    val eventId: UUID,
    val key: String,
    val payload: String,
    val occurredAt: Instant,
) {
    companion object {
        fun from(message: Message): MessageEvent = MessageEvent(
            eventId = message.eventId,
            key = message.key,
            payload = message.payload,
            occurredAt = message.occurredAt,
        )
    }
}
