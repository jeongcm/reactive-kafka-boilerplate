package org.example.reactivekafka.domain.message

import java.time.Instant
import java.util.UUID

/**
 * 메시지 저장 완료 사실을 다른 시스템에 알리기 위한 이벤트 계약이다.
 *
 * 소비자는 이를 후속 토픽으로 직접 발행할 수 있고, MySQL 저장 어댑터는 Outbox payload로 직렬화할 수 있다.
 * 직접 `db.message`로 발행되는 [eventId]는 Kafka 처리 시도마다 새로 생성되므로 replay 전후에 달라진다.
 * [sourceEventId]는 저장을 유발한 소비 원본 이벤트 ID이자 안정적인 멱등 키이고, [messageId]는 데이터베이스에
 * 생성된 메시지 레코드 ID다. 직접 발행 event ID는 MySQL 트랜잭션에서 별도로 생성되는 Outbox event ID와도 다르다.
 */
data class MessagePersistedEvent(
    /** 직접 발행 처리 시도에서 생성하며 replay 때 새로 부여하는 고유 식별자다. */
    val eventId: UUID,
    /** 소비한 원본 [MessageEvent]의 ID로, 동일 전달의 멱등성 키다. */
    val sourceEventId: UUID,
    /** 저장된 messages 레코드의 ID로, 이벤트가 가리키는 영속 엔터티 식별자다. */
    val messageId: UUID,
    val key: String,
    val payload: String,
    val savedAt: Instant,
)
