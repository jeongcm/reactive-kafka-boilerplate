package org.example.reactivekafka.domain.message

import java.time.Instant
import java.util.UUID

/**
 * Outbox 이벤트의 발행 작업 상태다.
 *
 * [PENDING]은 아직 수집되지 않은 상태, [PROCESSING]은 작업자가 임대해 발행 중인 상태,
 * [PUBLISHED]는 브로커 전송이 확정된 상태, [FAILED]는 재시도 한도 또는 복구 정책에 따라 보류된 상태다.
 */
enum class OutboxStatus {
    PENDING,
    PROCESSING,
    PUBLISHED,
    FAILED,
}

/**
 * 메시지 저장 트랜잭션 안에서 함께 기록되는 Outbox 레코드의 도메인 모델이다.
 *
 * [id]는 행 식별자, [eventId]는 외부로 발행할 이벤트 식별자, [sourceEventId]는 이 이벤트를 유발한
 * 소비 원본의 멱등성 키다. 발행 작업자는 상태·임대·재시도 필드로 동시 처리를 조정한다.
 */
data class OutboxEvent(
    /** Outbox 테이블 행을 식별하는 내부 ID다. */
    val id: UUID,
    /** 외부 발행 시 중복 제거와 추적에 사용하는 고유 이벤트 ID다. */
    val eventId: UUID,
    /** 저장을 유발한 소비 원본 이벤트 ID이며 동일 이벤트 재전달의 멱등성 기준이다. */
    val sourceEventId: UUID,
    val eventType: String,
    val aggregateType: String,
    val aggregateId: UUID,
    val payload: String,
    /** 작업자가 발행 가능 여부와 완료 여부를 판단하는 현재 상태다. */
    val status: OutboxStatus,
    val retryCount: Int,
    val occurredAt: Instant,
    val leaseUntil: Instant?,
    val claimToken: UUID?,
    val publishedAt: Instant?,
    val lastError: String?,
)
