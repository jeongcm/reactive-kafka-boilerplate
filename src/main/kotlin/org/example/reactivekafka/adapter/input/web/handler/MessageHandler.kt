package org.example.reactivekafka.adapter.input.web.handler

import com.fasterxml.jackson.databind.JsonNode
import org.example.reactivekafka.adapter.input.web.dto.PublishMessageRequest
import org.example.reactivekafka.adapter.input.web.dto.PublishMessageResponse
import org.example.reactivekafka.adapter.input.web.error.InvalidMessageRequestException
import org.example.reactivekafka.application.port.input.PublishMessageUseCase
import org.springframework.http.HttpStatus
import org.springframework.http.MediaType
import org.springframework.web.reactive.function.server.ServerRequest
import org.springframework.web.reactive.function.server.ServerResponse
import reactor.core.publisher.Mono

class MessageHandler(
    private val useCase: PublishMessageUseCase,
) {
    fun publish(request: ServerRequest): Mono<ServerResponse> =
        request.bodyToMono(JsonNode::class.java)
            .switchIfEmpty(Mono.error(InvalidMessageRequestException()))
            .map(::requireTextRequest)
            .flatMap { body ->
                if (body.key.isBlank() || body.payload.isBlank()) {
                    Mono.error(InvalidMessageRequestException())
                } else {
                    useCase.publish(body.key, body.payload)
                        .switchIfEmpty(Mono.error(IllegalStateException("Message publication completed without a result")))
                        .flatMap { result ->
                            ServerResponse.status(HttpStatus.CREATED)
                                .contentType(MediaType.APPLICATION_JSON)
                                .bodyValue(PublishMessageResponse.from(result))
                        }
                }
            }

    private fun requireTextRequest(body: JsonNode): PublishMessageRequest {
        val key = body.get("key")
        val payload = body.get("payload")
        if (!body.isObject || key == null || payload == null || !key.isTextual || !payload.isTextual) {
            throw InvalidMessageRequestException()
        }

        return PublishMessageRequest(key.textValue(), payload.textValue())
    }
}
