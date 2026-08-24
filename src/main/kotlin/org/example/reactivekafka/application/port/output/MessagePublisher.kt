package org.example.reactivekafka.application.port.output

import org.example.reactivekafka.domain.message.Message
import org.example.reactivekafka.domain.message.PublishResult
import reactor.core.publisher.Mono

fun interface MessagePublisher {
    fun publish(message: Message): Mono<PublishResult>
}
