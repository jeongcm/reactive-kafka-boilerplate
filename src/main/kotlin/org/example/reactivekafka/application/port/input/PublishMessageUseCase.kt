package org.example.reactivekafka.application.port.input

import org.example.reactivekafka.domain.message.PublishResult
import reactor.core.publisher.Mono

/**
 * 웹 등 입력 어댑터가 메시지 발행을 요청하는 애플리케이션 입력 포트다.
 * 구현체는 요청마다 추적 가능한 이벤트를 만들고, Kafka 수락 결과를 비동기로 보장한다.
 */
fun interface PublishMessageUseCase {
    /** 키와 본문을 발행하고 브로커가 확정한 기록 위치를 반환한다. */
    fun publish(key: String, payload: String): Mono<PublishResult>
}
