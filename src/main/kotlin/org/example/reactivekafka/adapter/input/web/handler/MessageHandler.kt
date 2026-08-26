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

/**
 * 메시지 발행 HTTP 요청을 유스케이스 호출로 변환하는 WebFlux 입력 어댑터다.
 * JSON 형태와 필수 문자열을 검증한 뒤 성공 결과만 HTTP 201 표현으로 반환한다.
 */
class MessageHandler(
    private val useCase: PublishMessageUseCase,
) {
    /** 요청 본문을 검증하고 비동기 발행 유스케이스 결과를 생성 응답으로 매핑한다. */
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
