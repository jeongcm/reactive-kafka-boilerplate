package org.example.reactivekafka.adapter.input.web.route

import io.mockk.every
import io.mockk.mockk
import io.mockk.verify
import org.example.reactivekafka.adapter.input.web.handler.MessageHandler
import org.example.reactivekafka.application.port.input.PublishMessageUseCase
import org.example.reactivekafka.domain.message.PublishResult
import org.junit.jupiter.api.Test
import org.springframework.http.MediaType
import org.springframework.test.web.reactive.server.WebTestClient
import reactor.core.publisher.Mono
import java.util.UUID

class MessageRouteTest {
    private val useCase = mockk<PublishMessageUseCase>()
    private val client = WebTestClient
        .bindToRouterFunction(MessageRoute(MessageHandler(useCase)).routes())
        .build()

    @Test
    fun `returns created JSON broker metadata after one publication`() {
        val eventId = UUID.fromString("7e57d004-2b97-4d48-bf87-67dc8b31af63")
        every { useCase.publish("customer-1", "hello") } returns
            Mono.just(PublishResult(eventId, "messages", 0, 11L))

        client.post().uri("/api/v1/messages")
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(mapOf("key" to "customer-1", "payload" to "hello"))
            .exchange()
            .expectStatus().isCreated
            .expectHeader().contentType(MediaType.APPLICATION_JSON)
            .expectBody()
            .jsonPath("$.eventId").isEqualTo(eventId.toString())
            .jsonPath("$.topic").isEqualTo("messages")
            .jsonPath("$.partition").isEqualTo(0)
            .jsonPath("$.offset").isEqualTo(11)

        verify(exactly = 1) { useCase.publish("customer-1", "hello") }
    }
}
