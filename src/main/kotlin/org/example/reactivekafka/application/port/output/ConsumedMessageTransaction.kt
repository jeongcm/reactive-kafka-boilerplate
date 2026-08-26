package org.example.reactivekafka.application.port.output

import org.example.reactivekafka.domain.message.MessageEvent
import org.example.reactivekafka.domain.message.PersistedMessage
import reactor.core.publisher.Mono

/**
 * 소비 메시지와 Outbox 기록을 하나의 저장 단위로 위임하는 애플리케이션 출력 포트다.
 * 구현체는 원본 이벤트 ID 기준 멱등성을 보장하고, 새 저장 또는 동등한 기존 저장 결과만 반환해야 한다.
 */
interface ConsumedMessageTransaction {
    /** 메시지·Outbox를 원자적으로 저장하거나 동등한 기존 메시지를 반환한다. */
    fun persist(event: MessageEvent): Mono<PersistedMessage>
}
