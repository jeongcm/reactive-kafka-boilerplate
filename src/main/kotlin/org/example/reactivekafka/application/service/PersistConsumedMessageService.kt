package org.example.reactivekafka.application.service

import org.example.reactivekafka.application.port.input.PersistConsumedMessageUseCase
import org.example.reactivekafka.application.port.output.ConsumedMessageTransaction
import org.example.reactivekafka.domain.message.MessageEvent
import org.example.reactivekafka.domain.message.MessagePersistedEvent
import java.util.UUID

/**
 * 소비 메시지 저장 유스케이스를 구현하는 애플리케이션 서비스다.
 * 저장 트랜잭션을 출력 포트에 위임하고, 호출자가 직접 후속 발행할 수 있도록 저장 결과를 [MessagePersistedEvent]로 변환한다.
 */
class PersistConsumedMessageService(
    private val transaction: ConsumedMessageTransaction,
    private val eventIdGenerator: () -> UUID = UUID::randomUUID,
) : PersistConsumedMessageUseCase {
    /** 멱등 저장 결과에 저장 완료 이벤트 ID를 부여해 호출자에게 반환한다. */
    override fun persist(event: MessageEvent) = transaction.persist(event)
        .map { persisted ->
            MessagePersistedEvent(
                eventId = eventIdGenerator(),
                sourceEventId = persisted.sourceEventId,
                messageId = persisted.messageId,
                key = persisted.key,
                payload = persisted.payload,
                savedAt = persisted.savedAt,
            )
        }
}
