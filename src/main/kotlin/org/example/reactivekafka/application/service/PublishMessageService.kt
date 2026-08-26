package org.example.reactivekafka.application.service

import org.example.reactivekafka.application.port.input.PublishMessageUseCase
import org.example.reactivekafka.application.port.output.MessagePublisher
import org.example.reactivekafka.domain.message.Message
import org.example.reactivekafka.domain.message.PublishResult
import reactor.core.publisher.Mono
import java.time.Clock
import java.time.Instant
import java.util.UUID

/**
 * 메시지 발행 유스케이스를 구현하는 애플리케이션 서비스다.
 * 요청 입력에 이벤트 ID와 발생 시각을 부여한 도메인 메시지를 만들고, 실제 전송은 출력 포트에 위임한다.
 */
class PublishMessageService(
    private val publisher: MessagePublisher,
    private val clock: Clock = Clock.systemUTC(),
) : PublishMessageUseCase {
    /** 요청마다 새 이벤트 ID를 생성해 메시지를 발행하고 브로커 결과를 그대로 전달한다. */
    override fun publish(key: String, payload: String): Mono<PublishResult> =
        publisher.publish(Message(UUID.randomUUID(), key, payload, Instant.now(clock)))
}
