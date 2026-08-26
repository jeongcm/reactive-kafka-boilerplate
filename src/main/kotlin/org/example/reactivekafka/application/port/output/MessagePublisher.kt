package org.example.reactivekafka.application.port.output

import org.example.reactivekafka.domain.message.Message
import org.example.reactivekafka.domain.message.PublishResult
import reactor.core.publisher.Mono

/**
 * 애플리케이션 서비스가 외부 메시지 브로커로 발행을 요청하는 출력 포트다.
 * 구현체는 실패를 오류 신호로 전달하고 성공 시 브로커가 확정한 발행 결과를 반환해야 한다.
 */
fun interface MessagePublisher {
    /** 도메인 메시지를 외부 브로커로 전송하고 확정 메타데이터를 반환한다. */
    fun publish(message: Message): Mono<PublishResult>
}
