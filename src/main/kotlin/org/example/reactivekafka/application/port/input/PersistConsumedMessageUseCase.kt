package org.example.reactivekafka.application.port.input

import org.example.reactivekafka.domain.message.MessageEvent
import org.example.reactivekafka.domain.message.MessagePersistedEvent
import reactor.core.publisher.Mono

/**
 * 메시지 소비 진입점이 호출하는 저장 유스케이스 포트다.
 * 구현체는 원본 이벤트를 멱등하게 저장하고 성공 시 호출자가 직접 후속 발행할 수 있는 저장 완료 이벤트를 비동기로 반환한다.
 */
interface PersistConsumedMessageUseCase {
    /** 원본 이벤트를 저장하고, 저장 완료를 나타내는 신규 이벤트를 반환한다. */
    fun persist(event: MessageEvent): Mono<MessagePersistedEvent>
}
