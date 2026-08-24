package org.example.reactivekafka.adapter.output.kafka

import io.mockk.every
import io.mockk.mockk
import io.mockk.slot
import org.apache.kafka.clients.producer.RecordMetadata
import org.apache.kafka.common.TopicPartition
import org.example.reactivekafka.application.exception.MessagePublicationException
import org.example.reactivekafka.domain.message.Message
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertSame
import reactor.core.publisher.Flux
import reactor.kafka.sender.KafkaSender
import reactor.kafka.sender.SenderRecord
import reactor.kafka.sender.SenderResult
import reactor.test.StepVerifier
import java.util.UUID

class ReactorKafkaMessagePublisherTest {
    private val sender = mockk<KafkaSender<String, String>>()
    private val publisher = ReactorKafkaMessagePublisher(sender, "messages")

    @Test
    fun `maps acknowledged record metadata and correlation id to publish result`() {
        val eventId = UUID.randomUUID()
        val senderResult = mockk<SenderResult<UUID>>()
        val record = slot<org.reactivestreams.Publisher<out SenderRecord<String, String, UUID>>>()
        every { senderResult.exception() } returns null
        every { senderResult.correlationMetadata() } returns eventId
        every { senderResult.recordMetadata() } returns
            RecordMetadata(TopicPartition("broker-topic", 2), 9L, 0, 0L, 0, 0)
        every { sender.send<UUID>(capture(record)) } returns Flux.just(senderResult)

        StepVerifier.create(publisher.publish(Message(eventId, "customer-1", "hello")))
            .assertNext { result ->
                assertEquals(eventId, result.eventId)
                assertEquals("broker-topic", result.topic)
                assertEquals(2, result.partition)
                assertEquals(9L, result.offset)
            }
            .verifyComplete()

        StepVerifier.create(Flux.from(record.captured))
            .assertNext { sent ->
                assertEquals("messages", sent.topic())
                assertEquals("customer-1", sent.key())
                assertEquals("hello", sent.value())
                assertEquals(eventId, sent.correlationMetadata())
            }
            .verifyComplete()
    }

    @Test
    fun `sender result failure preserves event id and cause in application publication exception`() {
        val eventId = UUID.fromString("dcfbb846-3d8e-46aa-a782-ab6bb18c3e93")
        val cause = IllegalStateException("broker unavailable")
        val senderResult = mockk<SenderResult<UUID>>()
        every { senderResult.exception() } returns cause
        every { sender.send<UUID>(any()) } returns Flux.just(senderResult)

        StepVerifier.create(publisher.publish(Message(eventId, "key", "payload")))
            .expectErrorSatisfies { error ->
                val publicationError = error as MessagePublicationException
                assertEquals(eventId, publicationError.eventId)
                assertSame(cause, publicationError.cause)
            }
            .verify()
    }

    @Test
    fun `reactive sender failure preserves event id and cause in application publication exception`() {
        val eventId = UUID.fromString("66a718c5-6042-4290-98fd-c57015f10c45")
        val cause = IllegalStateException("connection failed")
        every { sender.send<UUID>(any()) } returns Flux.error(cause)

        StepVerifier.create(publisher.publish(Message(eventId, "key", "payload")))
            .expectErrorSatisfies { error ->
                val publicationError = error as MessagePublicationException
                assertEquals(eventId, publicationError.eventId)
                assertSame(cause, publicationError.cause)
            }
            .verify()
    }
}
