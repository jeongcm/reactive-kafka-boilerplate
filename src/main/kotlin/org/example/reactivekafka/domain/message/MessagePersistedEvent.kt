package org.example.reactivekafka.domain.message

import java.time.Instant
import java.util.UUID

/**
 * 메시지 저장 완료 사실을 다른 시스템에 알리기 위한 이벤트 계약이다.
 *
 * 소비자는 이를 후속 토픽으로 직접 발행할 수 있고, MySQL 저장 어댑터는 Outbox payload로 직렬화할 수 있다.
 * [eventId]는 각 저장 완료 이벤트 인스턴스의 고유 ID, [sourceEventId]는 저장을 유발한 소비 원본 이벤트 ID,
 * [messageId]는 데이터베이스에 생성된 메시지 레코드 ID다. 세 값은 서로 다른 생명주기를 추적한다.
 */
data class MessagePersistedEvent(
    /** 저장 완료 이벤트 인스턴스 자체를 추적하는 고유 식별자다. */
    val eventId: UUID,
    /** 소비한 원본 [MessageEvent]의 ID로, 동일 전달의 멱등성 키다. */
    val sourceEventId: UUID,
    /** 저장된 messages 레코드의 ID로, 이벤트가 가리키는 영속 엔터티 식별자다. */
    val messageId: UUID,
    val key: String,
    val payload: String,
    val savedAt: Instant,
)
