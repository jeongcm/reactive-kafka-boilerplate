package org.example.reactivekafka.adapter.input.kafka

import com.fasterxml.jackson.databind.SerializationFeature
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import io.mockk.every
import io.mockk.mockk
import io.mockk.slot
import io.mockk.verify
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.example.reactivekafka.application.port.input.PersistConsumedMessageUseCase
import org.example.reactivekafka.application.port.output.ConsumedEventPublisher
import org.example.reactivekafka.domain.message.DeadLetterEvent
import org.example.reactivekafka.domain.message.DeadLetterReason
import org.example.reactivekafka.domain.message.MessageEvent
import org.example.reactivekafka.domain.message.MessagePersistedEvent
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Test
import reactor.core.publisher.Mono
import reactor.test.StepVerifier
import java.time.Instant
import java.util.UUID

class KafkaConsumedRecordProcessorTest {
    private val useCase = mockk<PersistConsumedMessageUseCase>()
    private val publisher = mockk<ConsumedEventPublisher>()
    private val objectMapper = jacksonObjectMapper()
        .registerModule(JavaTimeModule())
        .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
    private val processor = KafkaConsumedRecordProcessor(useCase, publisher, objectMapper)

    @Test
    fun `valid event is persisted before its returned result is published`() {
        val persisted = persistedEvent()
        val event = slot<MessageEvent>()
        every { useCase.persist(capture(event)) } returns Mono.just(persisted)
        every { publisher.publishPersisted(persisted) } returns Mono.empty()

        StepVerifier.create(processor.handle(validRecord()))
            .verifyComplete()

        assertEquals(EVENT_ID, event.captured.eventId)
        assertEquals("customer-1", event.captured.key)
        assertEquals("hello", event.captured.payload)
        assertEquals(OCCURRED_AT, event.captured.occurredAt)
        verify(ordering = io.mockk.Ordering.ORDERED) {
            useCase.persist(any())
            publisher.publishPersisted(persisted)
        }
        verify(exactly = 0) { publisher.publishDeadLetter(any()) }
    }

    @Test
    fun `database failure prevents result publication and escapes to the Kafka transaction`() {
        val cause = IllegalStateException("database failed")
        every { useCase.persist(any()) } returns Mono.error(cause)

        StepVerifier.create(processor.handle(validRecord()))
            .expectErrorSatisfies { assertSame(cause, it) }
            .verify()

        verify(exactly = 0) { publisher.publishPersisted(any()) }
        verify(exactly = 0) { publisher.publishDeadLetter(any()) }
    }

    @Test
    fun `result publication failure escapes after database commit for Kafka abort`() {
        val persisted = persistedEvent()
        val cause = IllegalStateException("result publish failed")
        every { useCase.persist(any()) } returns Mono.just(persisted)
        every { publisher.publishPersisted(persisted) } returns Mono.error(cause)

        StepVerifier.create(processor.handle(validRecord()))
            .expectErrorSatisfies { assertSame(cause, it) }
            .verify()
    }

    @Test
    fun `duplicate replay delegates the same source event to the idempotent persistence use case`() {
        val persisted = persistedEvent()
        val events = mutableListOf<MessageEvent>()
        every { useCase.persist(capture(events)) } returns Mono.just(persisted)
        every { publisher.publishPersisted(persisted) } returns Mono.empty()

        StepVerifier.create(processor.handle(validRecord()).then(processor.handle(validRecord(offset = 8L))))
            .verifyComplete()

        assertEquals(2, events.size)
        assertEquals(events[0], events[1])
        assertEquals(EVENT_ID, events[1].eventId)
    }

    @Test
    fun `malformed JSON is dead lettered without persistence or original payload`() {
        val dlt = slot<DeadLetterEvent>()
        every { publisher.publishDeadLetter(capture(dlt)) } returns Mono.empty()
        val record = ConsumerRecord(INPUT_TOPIC, 3, 29L, "secret-key", "{\"password\":")

        StepVerifier.create(processor.handle(record))
            .verifyComplete()

        assertEquals(
            DeadLetterEvent(DeadLetterReason.INVALID_JSON, INPUT_TOPIC, 3, 29L),
            dlt.captured,
        )
        verify(exactly = 0) { useCase.persist(any()) }
        verify(exactly = 0) { publisher.publishPersisted(any()) }
    }

    @Test
    fun `missing blank zero and non UTC required values are classified as validation failures`() {
        val invalidValues = listOf(
            """{"key":"customer-1","payload":"hello","occurredAt":"$OCCURRED_AT"}""",
            """{"eventId":"00000000-0000-0000-0000-000000000000","key":"customer-1","payload":"hello","occurredAt":"$OCCURRED_AT"}""",
            """{"eventId":"$EVENT_ID","key":"   ","payload":"hello","occurredAt":"$OCCURRED_AT"}""",
            """{"eventId":"$EVENT_ID","key":"customer-1","payload":" ","occurredAt":"$OCCURRED_AT"}""",
            """{"eventId":"$EVENT_ID","key":"customer-1","payload":"hello"}""",
            """{"eventId":"$EVENT_ID","key":"customer-1","payload":"hello","occurredAt":"0001-01-01T00:00:00Z"}""",
            """{"eventId":"$EVENT_ID","key":"customer-1","payload":"hello","occurredAt":"2026-08-26T10:02:03+09:00"}""",
        )
        val deadLetters = mutableListOf<DeadLetterEvent>()
        every { publisher.publishDeadLetter(capture(deadLetters)) } returns Mono.empty()

        StepVerifier.create(
            reactor.core.publisher.Flux.fromIterable(invalidValues)
                .concatMap { value -> processor.handle(ConsumerRecord(INPUT_TOPIC, 0, 4L, null, value)) },
        ).verifyComplete()

        assertEquals(7, deadLetters.size)
        deadLetters.forEach { assertEquals(DeadLetterReason.VALIDATION_FAILED, it.reason) }
        verify(exactly = 0) { useCase.persist(any()) }
    }

    private fun validRecord(offset: Long = 7L) = ConsumerRecord(
        INPUT_TOPIC,
        1,
        offset,
        "customer-1",
        """{"eventId":"$EVENT_ID","key":"customer-1","payload":"hello","occurredAt":"$OCCURRED_AT"}""",
    )

    private fun persistedEvent() = MessagePersistedEvent(
        eventId = UUID.fromString("f04392ec-ec04-4c8d-a34e-ff45e05fc758"),
        sourceEventId = EVENT_ID,
        messageId = UUID.fromString("9a39550b-fc73-4428-b3aa-0e8e3a2b5000"),
        key = "customer-1",
        payload = "hello",
        savedAt = Instant.parse("2026-08-26T01:02:04Z"),
    )

    private companion object {
        const val INPUT_TOPIC = "reactive-messages"
        val EVENT_ID: UUID = UUID.fromString("68119499-e9d3-42f5-ae67-0c2f192e6e3b")
        val OCCURRED_AT: Instant = Instant.parse("2026-08-26T01:02:03Z")
    }
}
