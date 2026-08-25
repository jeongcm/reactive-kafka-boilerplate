package org.example.reactivekafka.adapter.output.kafka

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.SerializationFeature
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import io.mockk.every
import io.mockk.mockk
import io.mockk.slot
import org.apache.kafka.clients.producer.RecordMetadata
import org.apache.kafka.common.TopicPartition
import org.example.reactivekafka.application.exception.MessagePublicationException
import org.example.reactivekafka.domain.message.Message
import org.example.reactivekafka.domain.message.PublishResult
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertDoesNotThrow
import org.junit.jupiter.api.Assertions.assertSame
import reactor.core.publisher.Mono
import reactor.core.publisher.Flux
import reactor.kafka.sender.KafkaSender
import reactor.kafka.sender.SenderRecord
import reactor.kafka.sender.SenderResult
import reactor.test.StepVerifier
import java.time.Instant
import java.util.UUID

class ReactorKafkaMessagePublisherTest {
    private val sender = mockk<KafkaSender<String, String>>()
    private val objectMapper = jacksonObjectMapper()
        .registerModule(JavaTimeModule())
        .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
    private val publisher = ReactorKafkaMessagePublisher(sender, objectMapper, "reactive-messages")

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

        StepVerifier.create(publisher.publish(Message(eventId, "customer-1", "hello", OCCURRED_AT)))
            .assertNext { result ->
                assertEquals(eventId, result.eventId)
                assertEquals("broker-topic", result.topic)
                assertEquals(2, result.partition)
                assertEquals(9L, result.offset)
            }
            .verifyComplete()

        StepVerifier.create(Flux.from(record.captured))
            .assertNext { sent ->
                assertEquals("reactive-messages", sent.topic())
                assertEquals("customer-1", sent.key())
                assertEquals(
                    """{"eventId":"$eventId","key":"customer-1","payload":"hello","occurredAt":"2026-08-25T01:02:03.456Z"}""",
                    sent.value(),
                )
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

        StepVerifier.create(publisher.publish(Message(eventId, "key", "payload", OCCURRED_AT)))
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

        StepVerifier.create(publisher.publish(Message(eventId, "key", "payload", OCCURRED_AT)))
            .expectErrorSatisfies { error ->
                val publicationError = error as MessagePublicationException
                assertEquals(eventId, publicationError.eventId)
                assertSame(cause, publicationError.cause)
            }
            .verify()
    }

    @Test
    fun `serialization failure is deferred and mapped to a reactive publication error`() {
        val eventId = UUID.fromString("ae14328f-42a8-4a81-9249-7aa7620c1400")
        val cause = IllegalArgumentException("serialization failed")
        val failingObjectMapper = object : ObjectMapper() {
            override fun writeValueAsString(value: Any?): String = throw cause
        }
        val failingPublisher = ReactorKafkaMessagePublisher(sender, failingObjectMapper, "reactive-messages")

        val publication = assertDoesNotThrow<Mono<PublishResult>> {
            failingPublisher.publish(Message(eventId, "key", "payload", OCCURRED_AT))
        }

        StepVerifier.create(publication)
            .expectErrorSatisfies { error ->
                val publicationError = error as MessagePublicationException
                assertEquals(eventId, publicationError.eventId)
                assertSame(cause, publicationError.cause)
            }
            .verify()
    }

    private companion object {
        val OCCURRED_AT: Instant = Instant.parse("2026-08-25T01:02:03.456Z")
    }
}
