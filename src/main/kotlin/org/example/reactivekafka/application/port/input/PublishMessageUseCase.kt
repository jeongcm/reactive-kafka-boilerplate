package org.example.reactivekafka.application.port.input

import org.example.reactivekafka.domain.message.PublishResult
import reactor.core.publisher.Mono

fun interface PublishMessageUseCase {
    fun publish(key: String, payload: String): Mono<PublishResult>
}
