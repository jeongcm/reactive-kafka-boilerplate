package org.example.reactivekafka.adapter.input.web.dto

import org.example.reactivekafka.domain.message.PublishResult
import java.util.UUID

/** Kafka 브로커가 메시지를 수락한 결과를 HTTP 응답 형식으로 변환한 DTO이다. */
data class PublishMessageResponse(
    val eventId: UUID,
    val topic: String,
    val partition: Int,
    val offset: Long,
) {
    /** 도메인 발행 결과를 외부 API 계약으로 변환한다. */
    companion object {
        fun from(result: PublishResult): PublishMessageResponse = PublishMessageResponse(
            eventId = result.eventId,
            topic = result.topic,
            partition = result.partition,
            offset = result.offset,
        )
    }
}
