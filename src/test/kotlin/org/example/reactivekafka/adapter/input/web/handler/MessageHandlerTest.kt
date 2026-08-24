package org.example.reactivekafka.adapter.input.web.handler

import io.mockk.every
import io.mockk.mockk
import io.mockk.verify
import org.example.reactivekafka.application.port.input.PublishMessageUseCase
import org.junit.jupiter.api.Test
import org.springframework.mock.web.reactive.function.server.MockServerRequest
import reactor.core.publisher.Mono
import reactor.test.StepVerifier
import tools.jackson.databind.json.JsonMapper

class MessageHandlerTest {
    private val useCase = mockk<PublishMessageUseCase>()
    private val handler = MessageHandler(useCase)

    @Test
    fun `valid input with an empty publication result propagates an unexpected failure`() {
        every { useCase.publish("customer-1", "hello") } returns Mono.empty()
        val request = MockServerRequest.builder()
            .body(Mono.just(JsonMapper().readTree("""{"key":"customer-1","payload":"hello"}""")))

        StepVerifier.create(handler.publish(request))
            .expectError(IllegalStateException::class.java)
            .verify()

        verify(exactly = 1) { useCase.publish("customer-1", "hello") }
    }
}
