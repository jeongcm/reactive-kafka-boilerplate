package org.example.reactivekafka.application.service

import org.example.reactivekafka.application.port.input.PublishMessageUseCase
import org.example.reactivekafka.application.port.output.MessagePublisher
import org.example.reactivekafka.domain.message.Message
import org.example.reactivekafka.domain.message.PublishResult
import reactor.core.publisher.Mono
import java.time.Clock
import java.time.Instant
import java.util.UUID

class PublishMessageService(
    private val publisher: MessagePublisher,
    private val clock: Clock = Clock.systemUTC(),
) : PublishMessageUseCase {
    override fun publish(key: String, payload: String): Mono<PublishResult> =
        publisher.publish(Message(UUID.randomUUID(), key, payload, Instant.now(clock)))
}
