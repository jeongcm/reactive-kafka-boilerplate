package org.example.reactivekafka.application.service

import io.mockk.every
import io.mockk.mockk
import io.mockk.slot
import io.mockk.verify
import org.example.reactivekafka.application.port.output.MessagePublisher
import org.example.reactivekafka.domain.message.Message
import org.example.reactivekafka.domain.message.PublishResult
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Assertions.assertEquals
import reactor.core.publisher.Mono
import reactor.test.StepVerifier

class PublishMessageServiceTest {
    private val publisher = mockk<MessagePublisher>()
    private val service = PublishMessageService(publisher)

    @Test
    fun `creates an event id and delegates publication`() {
        val message = slot<Message>()
        every { publisher.publish(capture(message)) } answers {
            Mono.just(PublishResult(message.captured.eventId, "messages", 1, 42L))
        }

        StepVerifier.create(service.publish("customer-1", "hello"))
            .assertNext { result ->
                assertEquals(message.captured.eventId, result.eventId)
                assertEquals("messages", result.topic)
                assertEquals(1, result.partition)
                assertEquals(42L, result.offset)
            }
            .verifyComplete()

        assertEquals("customer-1", message.captured.key)
        assertEquals("hello", message.captured.payload)
        verify(exactly = 1) { publisher.publish(any()) }
    }
}
