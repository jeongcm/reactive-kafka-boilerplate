package org.example.reactivekafka.domain.message

import java.time.Instant
import java.util.UUID

/**
 * 외부에서 소비되어 영속화할 메시지 이벤트의 도메인 표현이다.
 *
 * [eventId]는 생산자가 부여한 원본 이벤트 식별자로, 재전달 시 같은 값을 사용해 멱등성 판별의 기준이 된다.
 */
data class MessageEvent(
    /** 생산자가 부여한 원본 이벤트 ID이며 messages와 outbox의 중복 판별 키다. */
    val eventId: UUID,
    val key: String,
    val payload: String,
    val occurredAt: Instant,
) {
    /** 발행용 도메인 메시지를 전송 가능한 이벤트 표현으로 보존 변환한다. */
    companion object {
        fun from(message: Message): MessageEvent = MessageEvent(
            eventId = message.eventId,
            key = message.key,
            payload = message.payload,
            occurredAt = message.occurredAt,
        )
    }
}
