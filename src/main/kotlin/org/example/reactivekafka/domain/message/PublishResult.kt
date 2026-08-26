package org.example.reactivekafka.domain.message

import java.util.UUID

/**
 * Kafka가 메시지를 수락한 뒤 반환하는 발행 결과다.
 * [eventId]는 요청 원본과 결과를 연결하고 토픽·파티션·오프셋은 브로커에 기록된 정확한 위치를 나타낸다.
 */
data class PublishResult(
    val eventId: UUID,
    val topic: String,
    val partition: Int,
    val offset: Long,
)
