package org.example.reactivekafka.adapter.input.web.error

import org.example.reactivekafka.application.exception.MessagePublicationException
import org.example.reactivekafka.application.port.input.PublishMessageUseCase
import org.example.reactivekafka.domain.message.PublishResult
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.mockito.Mockito.doReturn
import org.mockito.Mockito.verifyNoInteractions
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.ApplicationContext
import org.springframework.http.MediaType
import org.springframework.test.context.bean.override.mockito.MockitoBean
import org.springframework.test.web.reactive.server.WebTestClient
import reactor.core.publisher.Mono
import tools.jackson.databind.JsonNode
import tools.jackson.databind.ObjectMapper
import java.util.UUID

@SpringBootTest(
    properties = [
        "spring.r2dbc.url=r2dbc:mysql://localhost:3306/reactive_kafka",
        "app.kafka.producer.bootstrap-servers=localhost:9092",
    ],
)
class MessageErrorIntegrationTest {
    @Autowired
    private lateinit var applicationContext: ApplicationContext

    @Autowired
    private lateinit var objectMapper: ObjectMapper

    @MockitoBean
    private lateinit var useCase: PublishMessageUseCase

    private lateinit var client: WebTestClient

    @BeforeEach
    fun setUp() {
        client = WebTestClient.bindToApplicationContext(applicationContext).build()
    }

    @Test
    fun `blank input uses the exact common bad request response`() {
        val body = postJson("""{"key":" ","payload":"hello"}""")
            .expectStatus().isBadRequest
            .expectCommonJsonBody()

        assertCommonError(body, 400, "INVALID_REQUEST", "key and payload must be non-blank")
    }

    @Test
    fun `empty JSON body uses the exact common bad request response`() {
        val body = client.post().uri("/api/v1/messages")
            .contentType(MediaType.APPLICATION_JSON)
            .exchange()
            .expectStatus().isBadRequest
            .expectCommonJsonBody()

        assertCommonError(body, 400, "INVALID_REQUEST", "key and payload must be non-blank")
    }

    @Test
    fun `malformed JSON uses the exact common bad request response`() {
        val body = postJson("""{"key":"customer-1","payload":"hello"""")
            .expectStatus().isBadRequest
            .expectCommonJsonBody()

        assertCommonError(body, 400, "INVALID_REQUEST", "key and payload must be non-blank")
    }

    @Test
    fun `non-text JSON values for either field use the exact bad request response without publishing`() {
        val wrongValues = listOf(
            "123",
            "true",
            """{"nested":"object"}""",
            """["array"]""",
            "null",
        )

        listOf("key", "payload").forEach { field ->
            wrongValues.forEach { wrongValue ->
                val json = if (field == "key") {
                    """{"key":$wrongValue,"payload":"hello"}"""
                } else {
                    """{"key":"customer-1","payload":$wrongValue}"""
                }

                val body = postJson(json)
                    .expectStatus().isBadRequest
                    .expectCommonJsonBody()

                assertCommonError(body, 400, "INVALID_REQUEST", "key and payload must be non-blank")
            }
        }

        verifyNoInteractions(useCase)
    }

    @Test
    fun `unsupported request content type preserves the framework status in the common response`() {
        val body = client.post().uri("/api/v1/messages")
            .accept(MediaType.APPLICATION_JSON)
            .contentType(MediaType.TEXT_PLAIN)
            .bodyValue("not-json")
            .exchange()
            .expectStatus().isEqualTo(415)
            .expectCommonJsonBody()

        assertCommonError(body, 415, "UNSUPPORTED_MEDIA_TYPE", "Unsupported Media Type")
    }

    @Test
    fun `non-matching route preserves not found semantics in the common response`() {
        val body = client.get().uri("/does-not-exist")
            .accept(MediaType.APPLICATION_JSON)
            .exchange()
            .expectStatus().isNotFound
            .expectCommonJsonBody()

        assertCommonError(body, 404, "NOT_FOUND", "Not Found", "/does-not-exist")
    }

    @Test
    fun `publication failure uses the exact common unavailable response`() {
        doReturn(
            Mono.error<PublishResult>(
                MessagePublicationException(
                    UUID.fromString("01120f79-a34b-476b-b470-b97e153dab1f"),
                    IllegalStateException("broker detail"),
                ),
            ),
        )
            .`when`(useCase).publish("customer-1", "hello")

        val body = postJson("""{"key":"customer-1","payload":"hello"}""")
            .expectStatus().isEqualTo(503)
            .expectCommonJsonBody()

        assertCommonError(
            body,
            503,
            "MESSAGE_PUBLICATION_FAILED",
            "Message publication is temporarily unavailable",
        )
        assertFalse(body.toString().contains("broker detail"))
    }

    @Test
    fun `unexpected failure uses the exact sanitized common internal error response`() {
        doReturn(Mono.error<PublishResult>(IllegalStateException("secret internal detail")))
            .`when`(useCase).publish("customer-1", "hello")

        val body = postJson("""{"key":"customer-1","payload":"hello"}""")
            .expectStatus().is5xxServerError
            .expectCommonJsonBody()

        assertCommonError(body, 500, "INTERNAL_SERVER_ERROR", "An unexpected error occurred")
        assertFalse(body.toString().contains("secret internal detail"))
    }

    @Test
    fun `empty publication result uses the exact sanitized common internal error response`() {
        doReturn(Mono.empty<PublishResult>())
            .`when`(useCase).publish("customer-1", "hello")

        val body = postJson("""{"key":"customer-1","payload":"hello"}""")
            .expectStatus().is5xxServerError
            .expectCommonJsonBody()

        assertCommonError(body, 500, "INTERNAL_SERVER_ERROR", "An unexpected error occurred")
    }

    private fun postJson(json: String): WebTestClient.ResponseSpec = client.post().uri("/api/v1/messages")
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue(json)
        .exchange()

    private fun WebTestClient.ResponseSpec.expectCommonJsonBody(): JsonNode {
        expectHeader().contentType(MediaType.APPLICATION_JSON)
        val bytes = expectBody().returnResult().responseBody
        assertNotNull(bytes)
        return objectMapper.readTree(bytes!!)
    }

    private fun assertCommonError(
        body: JsonNode,
        status: Int,
        code: String,
        message: String,
        path: String = "/api/v1/messages",
    ) {
        assertEquals(setOf("timestamp", "status", "code", "message", "path"), body.propertyNames().toSet())
        assertTrue(body["timestamp"].stringValue().isNotBlank())
        assertEquals(status, body["status"].asInt())
        assertEquals(code, body["code"].stringValue())
        assertEquals(message, body["message"].stringValue())
        assertEquals(path, body["path"].stringValue())
    }
}
