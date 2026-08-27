package org.example.reactivekafka.adapter.output.kafka

import com.fasterxml.jackson.databind.SerializationFeature
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import io.mockk.every
import io.mockk.mockk
import io.mockk.slot
import org.apache.kafka.clients.producer.RecordMetadata
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.errors.TimeoutException
import org.example.reactivekafka.domain.message.DeadLetterEvent
import org.example.reactivekafka.domain.message.DeadLetterReason
import org.example.reactivekafka.domain.message.MessagePersistedEvent
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Test
import org.reactivestreams.Publisher
import reactor.core.publisher.Flux
import reactor.kafka.sender.KafkaSender
import reactor.kafka.sender.SenderRecord
import reactor.kafka.sender.SenderResult
import reactor.test.StepVerifier
import java.time.Instant
import java.util.UUID

class ReactorKafkaConsumedEventPublisherTest {
    private val sender = mockk<KafkaSender<String, String>>()
    private val objectMapper = jacksonObjectMapper()
        .registerModule(JavaTimeModule())
        .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
    private val publisher = ReactorKafkaConsumedEventPublisher(sender, objectMapper, "db.message", "reactive-messages.DLT")

    @Test
    fun `persisted result is serialized to the result topic with its message key`() {
        val sent = slot<Publisher<out SenderRecord<String, String, Unit>>>()
        every { sender.send<Unit>(capture(sent)) } returns successfulSend()

        StepVerifier.create(publisher.publishPersisted(PERSISTED))
            .verifyComplete()

        StepVerifier.create(Flux.from(sent.captured))
            .assertNext { record ->
                assertEquals("db.message", record.topic())
                assertEquals("customer-1", record.key())
                assertEquals(
                    objectMapper.readTree(
                        """{"eventId":"e4ebc6df-bb7f-4554-a3ec-7a6b41499b2e","sourceEventId":"60cc2bc8-740a-4bea-99c8-af530d3bb89a","messageId":"865a1972-cb0a-4ca2-91d6-d78774c97cb5","key":"customer-1","payload":"hello","savedAt":"2026-08-26T01:02:03.456Z"}""",
                    ),
                    objectMapper.readTree(record.value()),
                )
            }
            .verifyComplete()
    }

    @Test
    fun `dead letter envelope contains only safe reason and source coordinates`() {
        val sent = slot<Publisher<out SenderRecord<String, String, Unit>>>()
        every { sender.send<Unit>(capture(sent)) } returns successfulSend()
        val originalSecret = "password=do-not-copy"

        StepVerifier.create(
            publisher.publishDeadLetter(
                DeadLetterEvent(DeadLetterReason.INVALID_JSON, "reactive-messages", 2, 19L),
            ),
        ).verifyComplete()

        StepVerifier.create(Flux.from(sent.captured))
            .assertNext { record ->
                assertEquals("reactive-messages.DLT", record.topic())
                assertEquals(null, record.key())
                assertEquals(
                    objectMapper.readTree(
                        """{"reason":"INVALID_JSON","sourceTopic":"reactive-messages","sourcePartition":2,"sourceOffset":19}""",
                    ),
                    objectMapper.readTree(record.value()),
                )
                assertFalse(record.value().contains(originalSecret))
            }
            .verifyComplete()
    }

    @Test
    fun `sender delivery failure is propagated for transaction abort and retry classification`() {
        val cause = TimeoutException("delivery timeout")
        val result = mockk<SenderResult<Unit>>()
        every { result.exception() } returns cause
        every { sender.send<Unit>(any()) } returns Flux.just(result)

        StepVerifier.create(publisher.publishPersisted(PERSISTED))
            .expectErrorSatisfies { assertSame(cause, it) }
            .verify()
    }

    private fun successfulSend(): Flux<SenderResult<Unit>> {
        val result = mockk<SenderResult<Unit>>()
        every { result.exception() } returns null
        every { result.recordMetadata() } returns RecordMetadata(TopicPartition("unused", 0), 0L, 0, 0L, 0, 0)
        every { result.correlationMetadata() } returns Unit
        return Flux.just(result)
    }

    private companion object {
        val PERSISTED = MessagePersistedEvent(
            eventId = UUID.fromString("e4ebc6df-bb7f-4554-a3ec-7a6b41499b2e"),
            sourceEventId = UUID.fromString("60cc2bc8-740a-4bea-99c8-af530d3bb89a"),
            messageId = UUID.fromString("865a1972-cb0a-4ca2-91d6-d78774c97cb5"),
            key = "customer-1",
            payload = "hello",
            savedAt = Instant.parse("2026-08-26T01:02:03.456Z"),
        )
    }
}
