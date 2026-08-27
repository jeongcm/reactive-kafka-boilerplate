package org.example.reactivekafka.application.service

import org.example.reactivekafka.application.port.output.ConsumedMessageTransaction
import org.example.reactivekafka.domain.message.MessageEvent
import org.example.reactivekafka.domain.message.PersistedMessage
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Test
import reactor.core.publisher.Flux
import reactor.core.publisher.Mono
import reactor.test.StepVerifier
import java.time.Instant
import java.util.UUID

class PersistConsumedMessageServiceTest {
    @Test
    fun `persist creates a new result event related to the stored message and source event`() {
        val sourceEventId = UUID.fromString("4ed46877-7552-48f0-944f-1c69305a5bc7")
        val messageId = UUID.fromString("c2075e69-f9d9-4423-bbee-1ae7d7a7f873")
        val resultEventId = UUID.fromString("ad4c53ec-85d0-4cfb-8189-96be4355d512")
        val savedAt = Instant.parse("2026-08-25T01:02:03.456789Z")
        val incoming = MessageEvent(
            eventId = sourceEventId,
            key = "customer-1",
            payload = """{"message":"hello mysql"}""",
            occurredAt = Instant.parse("2026-08-25T01:01:59.123456Z"),
        )
        val persisted = PersistedMessage(
            messageId = messageId,
            sourceEventId = sourceEventId,
            key = incoming.key,
            payload = incoming.payload,
            occurredAt = incoming.occurredAt,
            savedAt = savedAt,
        )
        val transaction = RecordingTransaction(persisted)
        val service = PersistConsumedMessageService(transaction) { resultEventId }

        StepVerifier.create(service.persist(incoming))
            .assertNext { result ->
                assertEquals(resultEventId, result.eventId)
                assertEquals(sourceEventId, result.sourceEventId)
                assertEquals(messageId, result.messageId)
                assertEquals(incoming.key, result.key)
                assertEquals(incoming.payload, result.payload)
                assertEquals(savedAt, result.savedAt)
            }
            .verifyComplete()

        assertEquals(incoming, transaction.received)
    }

    @Test
    fun `Kafka replay creates a new direct event ID while retaining the stable source and message IDs`() {
        val sourceEventId = UUID.fromString("4ed46877-7552-48f0-944f-1c69305a5bc7")
        val messageId = UUID.fromString("c2075e69-f9d9-4423-bbee-1ae7d7a7f873")
        val directEventIds = ArrayDeque(
            listOf(
                UUID.fromString("ad4c53ec-85d0-4cfb-8189-96be4355d512"),
                UUID.fromString("7c6fcd81-3d30-4ac9-b9ed-a44d0aa9edff"),
            ),
        )
        val incoming = MessageEvent(
            eventId = sourceEventId,
            key = "customer-1",
            payload = "hello replay",
            occurredAt = Instant.parse("2026-08-25T01:01:59Z"),
        )
        val persisted = PersistedMessage(
            messageId = messageId,
            sourceEventId = sourceEventId,
            key = incoming.key,
            payload = incoming.payload,
            occurredAt = incoming.occurredAt,
            savedAt = Instant.parse("2026-08-25T01:02:03Z"),
        )
        val service = PersistConsumedMessageService(RecordingTransaction(persisted), directEventIds::removeFirst)

        StepVerifier.create(Flux.concat(service.persist(incoming), service.persist(incoming)).collectList())
            .assertNext { replayResults ->
                assertNotEquals(replayResults[0].eventId, replayResults[1].eventId)
                assertEquals(sourceEventId, replayResults[0].sourceEventId)
                assertEquals(sourceEventId, replayResults[1].sourceEventId)
                assertEquals(messageId, replayResults[0].messageId)
                assertEquals(messageId, replayResults[1].messageId)
            }
            .verifyComplete()
    }

    private class RecordingTransaction(
        private val result: PersistedMessage,
    ) : ConsumedMessageTransaction {
        var received: MessageEvent? = null

        override fun persist(event: MessageEvent): Mono<PersistedMessage> {
            received = event
            return Mono.just(result)
        }
    }
}
