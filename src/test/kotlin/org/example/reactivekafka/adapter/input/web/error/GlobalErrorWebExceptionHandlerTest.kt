package org.example.reactivekafka.adapter.input.web.error

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.SerializationFeature
import com.fasterxml.jackson.databind.json.JsonMapper
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule
import org.example.reactivekafka.application.exception.MessagePublicationException
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.springframework.http.MediaType
import org.springframework.http.HttpStatus
import org.springframework.mock.http.server.reactive.MockServerHttpRequest
import org.springframework.mock.web.server.MockServerWebExchange
import org.springframework.web.ErrorResponseException
import reactor.test.StepVerifier
import java.util.UUID

class GlobalErrorWebExceptionHandlerTest {
    private val objectMapper = JsonMapper.builder()
        .addModule(JavaTimeModule())
        .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
        .build()
    private val handler = GlobalErrorWebExceptionHandler(objectMapper)

    @Test
    fun `maps invalid message request to the exact common bad request response`() {
        val body = handle(InvalidMessageRequestException())

        assertCommonError(
            body = body,
            status = 400,
            code = "INVALID_REQUEST",
            message = "key and payload must be non-blank",
        )
    }

    @Test
    fun `maps publication failure to the exact safe unavailable response`() {
        val body = handle(
            MessagePublicationException(
                UUID.fromString("95c67342-6257-4879-86ad-f89a735d14f2"),
                IllegalStateException("broker unavailable"),
            ),
        )

        assertCommonError(
            body = body,
            status = 503,
            code = "MESSAGE_PUBLICATION_FAILED",
            message = "Message publication is temporarily unavailable",
        )
        assertFalse(body.toString().contains("broker unavailable"))
    }

    @Test
    fun `maps unexpected failure to the exact sanitized internal error response`() {
        val body = handle(IllegalStateException("secret internal detail"))

        assertCommonError(
            body = body,
            status = 500,
            code = "INTERNAL_SERVER_ERROR",
            message = "An unexpected error occurred",
        )
        assertFalse(body.toString().contains("secret internal detail"))
    }

    @Test
    fun `preserves a framework HTTP status with a stable safe common response`() {
        val body = handle(ErrorResponseException(HttpStatus.CONFLICT))

        assertCommonError(
            body = body,
            status = 409,
            code = "CONFLICT",
            message = "Conflict",
        )
    }

    @Test
    fun `rethrows the original exception when the response is committed`() {
        val exchange = exchange()
        exchange.response.setComplete().block()
        val exception = IllegalStateException("already committed")

        StepVerifier.create(handler.handle(exchange, exception))
            .expectErrorMatches { actual -> actual === exception }
            .verify()
    }

    private fun handle(exception: Throwable): JsonNode {
        val exchange = exchange()

        handler.handle(exchange, exception).block()

        assertEquals(MediaType.APPLICATION_JSON, exchange.response.headers.contentType)
        val body = exchange.response.bodyAsString.block() ?: error("Missing error response body")
        return objectMapper.readTree(body).also { json ->
            assertEquals(json["status"].asInt(), exchange.response.statusCode?.value())
        }
    }

    private fun exchange(): MockServerWebExchange = MockServerWebExchange.from(
        MockServerHttpRequest.post("/api/v1/messages").build(),
    )

    private fun assertCommonError(
        body: JsonNode,
        status: Int,
        code: String,
        message: String,
    ) {
        assertEquals(setOf("timestamp", "status", "code", "message", "path"), body.fieldNames().asSequence().toSet())
        assertTrue(body["timestamp"].textValue().isNotBlank())
        assertEquals(status, body["status"].asInt())
        assertEquals(code, body["code"].textValue())
        assertEquals(message, body["message"].textValue())
        assertEquals("/api/v1/messages", body["path"].textValue())
    }
}
