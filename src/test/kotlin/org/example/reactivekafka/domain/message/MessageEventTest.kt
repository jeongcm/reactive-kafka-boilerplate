package org.example.reactivekafka.domain.message

import com.fasterxml.jackson.databind.SerializationFeature
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import java.time.Instant
import java.util.UUID

class MessageEventTest {
    private val objectMapper = jacksonObjectMapper()
        .registerModule(JavaTimeModule())
        .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)

    @Test
    fun `maps a domain message to the exact common event JSON`() {
        val message = Message(
            eventId = UUID.fromString("98477705-f622-4d81-8431-66140e812fbf"),
            key = "customer-1",
            payload = "hello",
            occurredAt = Instant.parse("2026-08-25T01:02:03.456Z"),
        )

        val json = objectMapper.valueToTree<com.fasterxml.jackson.databind.JsonNode>(MessageEvent.from(message))

        assertEquals(
            objectMapper.readTree(
                """{"eventId":"98477705-f622-4d81-8431-66140e812fbf","key":"customer-1","payload":"hello","occurredAt":"2026-08-25T01:02:03.456Z"}""",
            ),
            json,
        )
        assertEquals(setOf("eventId", "key", "payload", "occurredAt"), json.fieldNames().asSequence().toSet())
    }
}
