package org.example.reactivekafka.adapter.output.mysql

import com.fasterxml.jackson.databind.JsonMappingException
import com.fasterxml.jackson.databind.ObjectMapper
import io.mockk.every
import io.mockk.mockk
import org.example.reactivekafka.domain.message.MessageEvent
import org.example.reactivekafka.domain.message.MessagePersistedEvent
import org.example.reactivekafka.domain.message.PersistedMessage
import org.junit.jupiter.api.Assertions.assertDoesNotThrow
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.transaction.reactive.TransactionalOperator
import reactor.core.publisher.Mono
import reactor.test.StepVerifier
import java.io.IOException
import java.time.Clock
import java.time.Instant
import java.time.ZoneId
import java.time.ZoneOffset
import java.util.UUID

class R2dbcConsumedMessageTransactionTest {
    @Test
    fun `persist defers ids time and serialization and reports serialization failure reactively`() {
        val serializationFailure = JsonMappingException.fromUnexpectedIOE(IOException("cannot serialize outbox"))
        val objectMapper = mockk<ObjectMapper>()
        every { objectMapper.writeValueAsString(any<MessagePersistedEvent>()) } throws serializationFailure
        val clock = CountingClock(Instant.parse("2026-08-25T01:02:03.456789Z"))
        var generatedIdCount = 0
        val transaction = R2dbcConsumedMessageTransaction(
            databaseClient = mockk<DatabaseClient>(),
            transactionalOperator = mockk<TransactionalOperator>(),
            objectMapper = objectMapper,
            clock = clock,
            idGenerator = {
                generatedIdCount += 1
                UUID.randomUUID()
            },
        )
        val event = MessageEvent(
            eventId = UUID.fromString("4ed46877-7552-48f0-944f-1c69305a5bc7"),
            key = "customer-1",
            payload = """{"message":"hello mysql"}""",
            occurredAt = Instant.parse("2026-08-25T01:01:59.123456Z"),
        )

        var publisher: Mono<PersistedMessage>? = null
        assertDoesNotThrow { publisher = transaction.persist(event) }

        assertEquals(0, generatedIdCount)
        assertEquals(0, clock.invocationCount)
        StepVerifier.create(publisher!!)
            .expectErrorSatisfies { failure -> assertSame(serializationFailure, failure) }
            .verify()
        assertTrue(generatedIdCount > 0)
        assertEquals(1, clock.invocationCount)
    }

    private class CountingClock(
        private val fixedInstant: Instant,
    ) : Clock() {
        var invocationCount = 0
            private set

        override fun getZone(): ZoneId = ZoneOffset.UTC

        override fun withZone(zone: ZoneId): Clock = this

        override fun instant(): Instant {
            invocationCount += 1
            return fixedInstant
        }
    }
}
