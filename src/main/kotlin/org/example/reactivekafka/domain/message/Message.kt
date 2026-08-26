package org.example.reactivekafka.domain.message

import java.time.Instant
import java.util.UUID

/**
 * 발행 유스케이스가 Kafka로 보낼 원본 메시지 도메인 모델이다.
 *
 * [eventId]는 발행 시도 전체를 추적하는 고유 식별자이며, 이후 전송 이벤트와 발행 결과의 상관관계 키로 유지된다.
 */
data class Message(
    /** 발행 요청과 Kafka 레코드를 상관관계로 묶는 불변 이벤트 식별자다. */
    val eventId: UUID,
    val key: String,
    val payload: String,
    val occurredAt: Instant,
)
