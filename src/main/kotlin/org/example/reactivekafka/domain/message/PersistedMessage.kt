package org.example.reactivekafka.domain.message

import java.time.Instant
import java.util.UUID

/**
 * 소비 이벤트를 messages 테이블에 저장한 결과를 나타내는 도메인 모델이다.
 *
 * [messageId]는 새 영속 레코드의 ID이고 [sourceEventId]는 이를 만든 원본 소비 이벤트 ID로,
 * 동일한 [sourceEventId] 재수신 시 기존 결과를 반환하기 위한 멱등성 키다.
 */
data class PersistedMessage(
    /** messages 테이블 행을 식별하는 새 메시지 ID다. */
    val messageId: UUID,
    /** 이 메시지를 생성한 원본 소비 이벤트의 ID이자 중복 저장 방지 키다. */
    val sourceEventId: UUID,
    val key: String,
    val payload: String,
    val occurredAt: Instant,
    val savedAt: Instant,
)
