package org.example.reactivekafka.domain.message

import java.time.Instant
import java.util.UUID

data class Message(
    val eventId: UUID,
    val key: String,
    val payload: String,
    val occurredAt: Instant,
)
