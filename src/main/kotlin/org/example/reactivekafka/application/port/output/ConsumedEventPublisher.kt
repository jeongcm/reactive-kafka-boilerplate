package org.example.reactivekafka.application.port.output

import org.example.reactivekafka.domain.message.DeadLetterEvent
import org.example.reactivekafka.domain.message.MessagePersistedEvent
import reactor.core.publisher.Mono

/** 현재 소비 Kafka 트랜잭션에 저장 결과 또는 DLT 이벤트를 추가하는 출력 포트다. */
interface ConsumedEventPublisher {
    /** 저장 완료 이벤트를 결과 Topic에 발행하고 broker 확인까지 기다린다. */
    fun publishPersisted(event: MessagePersistedEvent): Mono<Void>

    /** 원문이 제거된 안전한 실패 envelope를 DLT에 발행하고 broker 확인까지 기다린다. */
    fun publishDeadLetter(event: DeadLetterEvent): Mono<Void>
}
