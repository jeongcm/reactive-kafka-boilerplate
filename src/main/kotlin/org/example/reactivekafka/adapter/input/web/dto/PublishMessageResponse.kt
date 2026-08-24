package org.example.reactivekafka.adapter.input.web.dto

import org.example.reactivekafka.domain.message.PublishResult
import java.util.UUID

data class PublishMessageResponse(
    val eventId: UUID,
    val topic: String,
    val partition: Int,
    val offset: Long,
) {
    companion object {
        fun from(result: PublishResult): PublishMessageResponse = PublishMessageResponse(
            eventId = result.eventId,
            topic = result.topic,
            partition = result.partition,
            offset = result.offset,
        )
    }
}
