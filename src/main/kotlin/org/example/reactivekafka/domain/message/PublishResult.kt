package org.example.reactivekafka.domain.message

import java.util.UUID

data class PublishResult(
    val eventId: UUID,
    val topic: String,
    val partition: Int,
    val offset: Long,
)
