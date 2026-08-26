package org.example.reactivekafka.adapter.output.mysql

import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import org.example.reactivekafka.domain.message.MessageEvent
import org.example.reactivekafka.domain.message.MessagePersistedEvent
import org.example.reactivekafka.domain.message.OutboxEvent
import org.example.reactivekafka.domain.message.OutboxStatus
import org.example.reactivekafka.domain.message.PersistedMessage
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.time.Instant
import java.util.UUID

class DuplicateMessageSemanticsTest {
    private val objectMapper = jacksonObjectMapper().findAndRegisterModules()
    private val sourceEventId = UUID.fromString("4ed46877-7552-48f0-944f-1c69305a5bc7")
    private val messageId = UUID.fromString("c2075e69-f9d9-4423-bbee-1ae7d7a7f873")
    private val outboxRowId = UUID.fromString("4e3a931c-8e66-442e-a004-c38091f30800")
    private val outboxEventId = UUID.fromString("ad4c53ec-85d0-4cfb-8189-96be4355d512")
    private val occurredAt = Instant.parse("2026-08-25T01:01:59.123456Z")
    private val savedAt = Instant.parse("2026-08-25T01:02:03.456789Z")

    @Test
    fun `message comparison uses key payload and UTC microsecond occurred at`() {
        val (incoming, persisted, outbox) = matchingFixture(
            incomingOccurredAt = Instant.parse("2026-08-25T01:01:59.123456999Z"),
        )

        assertTrue(DuplicateMessageSemantics.matches(incoming, persisted, outbox, objectMapper))
        assertFalse(DuplicateMessageSemantics.matches(incoming.copy(key = "customer-2"), persisted, outbox, objectMapper))
        assertFalse(DuplicateMessageSemantics.matches(incoming.copy(payload = "different"), persisted, outbox, objectMapper))
        assertFalse(
            DuplicateMessageSemantics.matches(
                incoming.copy(occurredAt = Instant.parse("2026-08-25T01:01:59.123457Z")),
                persisted,
                outbox,
                objectMapper,
            ),
        )
    }

    @Test
    fun `outbox row comparison rejects each changed immutable relation`() {
        val (incoming, persisted, outbox) = matchingFixture()
        val otherId = UUID.fromString("d0f89a96-c74f-4a10-a7ff-0ce4074450ee")
        val mismatches = listOf(
            "event ID" to outbox.copy(eventId = otherId),
            "source event ID" to outbox.copy(sourceEventId = otherId),
            "event type" to outbox.copy(eventType = "OTHER"),
            "aggregate type" to outbox.copy(aggregateType = "OTHER"),
            "aggregate ID" to outbox.copy(aggregateId = otherId),
        )

        mismatches.forEach { (name, mismatch) ->
            assertFalse(
                DuplicateMessageSemantics.matches(incoming, persisted, mismatch, objectMapper),
                "$name mutation was accepted",
            )
        }
    }

    @Test
    fun `outbox row and event UUIDs must be nonzero and independent`() {
        val (incoming, persisted, outbox) = matchingFixture()
        val nilUuid = UUID(0, 0)
        val mismatches = listOf(
            "nil message ID" to (persisted.copy(messageId = nilUuid) to outbox),
            "message ID equals source event ID" to (persisted.copy(messageId = incoming.eventId) to outbox),
            "nil outbox row ID" to (persisted to outbox.copy(id = nilUuid)),
            "nil outbox event ID" to (persisted to outbox.copy(eventId = nilUuid)),
            "row ID equals outbox event ID" to (persisted to outbox.copy(id = outbox.eventId)),
            "row ID equals source event ID" to (persisted to outbox.copy(id = incoming.eventId)),
            "row ID equals message ID" to (persisted to outbox.copy(id = persisted.messageId)),
            "outbox event ID equals source event ID" to (persisted to outbox.copy(eventId = incoming.eventId)),
            "outbox event ID equals message ID" to (persisted to outbox.copy(eventId = persisted.messageId)),
        )

        mismatches.forEach { (name, records) ->
            assertFalse(
                DuplicateMessageSemantics.matches(incoming, records.first, records.second, objectMapper),
                "$name was accepted",
            )
        }
    }

    @Test
    fun `outbox payload comparison rejects each changed persisted event field`() {
        val (incoming, persisted, outbox) = matchingFixture()
        val otherId = UUID.fromString("d0f89a96-c74f-4a10-a7ff-0ce4074450ee")
        val matchingPayload = MessagePersistedEvent(
            eventId = outbox.eventId,
            sourceEventId = incoming.eventId,
            messageId = persisted.messageId,
            key = incoming.key,
            payload = incoming.payload,
            savedAt = persisted.savedAt,
        )
        val mismatches = listOf(
            "event ID" to matchingPayload.copy(eventId = otherId),
            "source event ID" to matchingPayload.copy(sourceEventId = otherId),
            "message ID" to matchingPayload.copy(messageId = otherId),
            "key" to matchingPayload.copy(key = "customer-2"),
            "payload" to matchingPayload.copy(payload = "different"),
            "saved at" to matchingPayload.copy(savedAt = savedAt.plusNanos(1_000)),
        )

        mismatches.forEach { (name, mismatch) ->
            assertFalse(
                DuplicateMessageSemantics.matches(
                    incoming,
                    persisted,
                    outbox.copy(payload = objectMapper.writeValueAsString(mismatch)),
                    objectMapper,
                ),
                "payload $name mutation was accepted",
            )
        }
    }

    @Test
    fun `outbox occurred at must equal the persisted saved at at microsecond precision`() {
        val (incoming, persisted, outbox) = matchingFixture()

        assertTrue(
            DuplicateMessageSemantics.matches(
                incoming,
                persisted,
                outbox.copy(occurredAt = savedAt.plusNanos(999)),
                objectMapper,
            ),
        )
        assertFalse(
            DuplicateMessageSemantics.matches(
                incoming,
                persisted,
                outbox.copy(occurredAt = savedAt.plusNanos(1_000)),
                objectMapper,
            ),
        )
    }

    @Test
    fun `relay status changes preserve the outbox immutable meaning`() {
        val (incoming, persisted, outbox) = matchingFixture()
        val relayStates = listOf(
            outbox,
            outbox.copy(
                status = OutboxStatus.PROCESSING,
                retryCount = 2,
                leaseUntil = savedAt.plusSeconds(30),
                claimToken = UUID.fromString("d0f89a96-c74f-4a10-a7ff-0ce4074450ee"),
            ),
            outbox.copy(
                status = OutboxStatus.PUBLISHED,
                retryCount = 2,
                publishedAt = savedAt.plusSeconds(1),
            ),
        )

        relayStates.forEach { state ->
            assertTrue(DuplicateMessageSemantics.matches(incoming, persisted, state, objectMapper))
        }
    }

    private fun matchingFixture(
        incomingOccurredAt: Instant = occurredAt,
    ): Triple<MessageEvent, PersistedMessage, OutboxEvent> {
        val incoming = MessageEvent(
            eventId = sourceEventId,
            key = "customer-1",
            payload = """{"message":"hello mysql"}""",
            occurredAt = incomingOccurredAt,
        )
        val persisted = PersistedMessage(
            messageId = messageId,
            sourceEventId = sourceEventId,
            key = incoming.key,
            payload = incoming.payload,
            occurredAt = occurredAt,
            savedAt = savedAt,
        )
        val payload = objectMapper.writeValueAsString(
            MessagePersistedEvent(
                eventId = outboxEventId,
                sourceEventId = sourceEventId,
                messageId = messageId,
                key = incoming.key,
                payload = incoming.payload,
                savedAt = savedAt,
            ),
        )
        val outbox = OutboxEvent(
            id = outboxRowId,
            eventId = outboxEventId,
            sourceEventId = sourceEventId,
            eventType = "MESSAGE_SAVED",
            aggregateType = "MESSAGE",
            aggregateId = messageId,
            payload = payload,
            status = OutboxStatus.PENDING,
            retryCount = 0,
            occurredAt = savedAt,
            leaseUntil = null,
            claimToken = null,
            publishedAt = null,
            lastError = null,
        )
        return Triple(incoming, persisted, outbox)
    }
}
