package org.example.reactivekafka.adapter.input.kafka

import io.mockk.every
import io.mockk.mockk
import io.mockk.verify
import io.r2dbc.spi.R2dbcTransientResourceException
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.common.KafkaException
import org.apache.kafka.common.errors.TimeoutException
import org.apache.kafka.common.errors.InvalidProducerEpochException
import org.apache.kafka.common.errors.OutOfOrderSequenceException
import org.apache.kafka.common.errors.ProducerFencedException
import org.apache.kafka.common.errors.TransactionalIdAuthorizationException
import org.apache.kafka.common.errors.UnsupportedVersionException
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.MethodSource
import reactor.core.publisher.Flux
import reactor.core.publisher.Mono
import reactor.core.publisher.Sinks
import reactor.core.scheduler.Schedulers
import reactor.kafka.receiver.KafkaReceiver
import reactor.kafka.sender.KafkaSender
import reactor.kafka.sender.TransactionManager
import reactor.test.StepVerifier
import reactor.test.scheduler.VirtualTimeScheduler
import java.time.Duration
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.stream.Stream

class ReactiveMessageConsumerTest {
    private val receiver = mockk<KafkaReceiver<String, String>>()
    private val sender = mockk<KafkaSender<String, String>>(relaxUnitFun = true)
    private val transactionManager = mockk<TransactionManager>()
    private val handler = mockk<ConsumedRecordHandler>()

    @Test
    fun `successful exactly once batch commits after every record completes`() {
        arrangeBatch()
        every { handler.handle(RECORD) } returns Mono.empty()
        every { transactionManager.commit<Void>() } returns Mono.empty()
        every { transactionManager.abort<Void>() } returns Mono.empty()

        StepVerifier.create(consumer(maxAttempts = 3).receive().next())
            .expectNext(Unit)
            .verifyComplete()

        verify(exactly = 1) { receiver.receiveExactlyOnce(transactionManager) }
        verify(exactly = 1) { transactionManager.commit<Void>() }
        verify(exactly = 0) { transactionManager.abort<Void>() }
    }

    @Test
    fun `record failure aborts the Kafka transaction and does not commit`() {
        val cause = IllegalStateException("database failure")
        arrangeBatch()
        every { handler.handle(RECORD) } returns Mono.error(cause)
        every { transactionManager.commit<Void>() } returns Mono.empty()
        every { transactionManager.abort<Void>() } returns Mono.empty()

        StepVerifier.create(consumer(maxAttempts = 3).receive().next())
            .expectErrorSatisfies { assertSame(cause, it) }
            .verify()

        verify(exactly = 0) { transactionManager.commit<Void>() }
        verify(exactly = 1) { transactionManager.abort<Void>() }
    }

    @Test
    fun `transient database failures retry the aborted delivery at 100 and 200 milliseconds`() {
        val attempts = AtomicInteger()
        arrangeBatch()
        every { handler.handle(RECORD) } answers {
            if (attempts.incrementAndGet() < 3) Mono.error(R2dbcTransientResourceException("temporary database failure"))
            else Mono.empty()
        }
        every { transactionManager.commit<Void>() } returns Mono.empty()
        every { transactionManager.abort<Void>() } returns Mono.empty()

        StepVerifier.withVirtualTime { consumer(maxAttempts = 3).receive().next() }
            .thenAwait(Duration.ofMillis(299))
            .expectNoEvent(Duration.ofMillis(1))
            .expectNext(Unit)
            .verifyComplete()

        assertEquals(3, attempts.get())
        verify(exactly = 2) { transactionManager.abort<Void>() }
        verify(exactly = 1) { transactionManager.commit<Void>() }
    }

    @Test
    fun `transient Kafka output failure replays the same record and then commits`() {
        val attempts = AtomicInteger()
        arrangeBatch()
        every { handler.handle(RECORD) } answers {
            if (attempts.incrementAndGet() == 1) Mono.error(TimeoutException("temporary Kafka failure"))
            else Mono.empty()
        }
        every { transactionManager.commit<Void>() } returns Mono.empty()
        every { transactionManager.abort<Void>() } returns Mono.empty()

        StepVerifier.withVirtualTime { consumer(maxAttempts = 3).receive().next() }
            .thenAwait(Duration.ofMillis(100))
            .expectNext(Unit)
            .verifyComplete()

        assertEquals(2, attempts.get())
        verify(exactly = 1) { transactionManager.abort<Void>() }
        verify(exactly = 1) { transactionManager.commit<Void>() }
    }

    @Test
    fun `retry exhaustion aborts three attempts and surfaces the original runtime error`() {
        val cause = TimeoutException("Kafka remains unavailable")
        arrangeBatch()
        every { handler.handle(RECORD) } returns Mono.error(cause)
        every { transactionManager.commit<Void>() } returns Mono.empty()
        every { transactionManager.abort<Void>() } returns Mono.empty()

        StepVerifier.withVirtualTime { consumer(maxAttempts = 3).receive().next() }
            .thenAwait(Duration.ofMillis(300))
            .expectErrorSatisfies { assertSame(cause, it) }
            .verify()

        verify(exactly = 3) { handler.handle(RECORD) }
        verify(exactly = 3) { transactionManager.abort<Void>() }
        verify(exactly = 0) { transactionManager.commit<Void>() }
    }

    @Test
    fun `outer retry exhaustion awaits one cleanup and suppresses close failure on the original error`() {
        val cause = TimeoutException("Kafka remains unavailable")
        val closeFailure = IllegalStateException("sender close failure")
        arrangeBatch()
        every { handler.handle(RECORD) } returns Mono.error(cause)
        every { transactionManager.commit<Void>() } returns Mono.empty()
        every { transactionManager.abort<Void>() } returns Mono.empty()
        every { sender.close() } throws closeFailure

        StepVerifier.withVirtualTime { consumer(maxAttempts = 3).receive().next() }
            .thenAwait(Duration.ofMillis(300))
            .expectErrorSatisfies { failure ->
                assertSame(cause, failure)
                assertEquals(listOf(closeFailure), failure.suppressed.toList())
            }
            .verify()

        verify(exactly = 1) { sender.close() }
    }

    @Test
    fun `fatal Kafka failure aborts once without retry`() {
        val cause = KafkaException("fatal transaction failure")
        arrangeBatch()
        every { handler.handle(RECORD) } returns Mono.error(cause)
        every { transactionManager.commit<Void>() } returns Mono.empty()
        every { transactionManager.abort<Void>() } returns Mono.empty()

        StepVerifier.withVirtualTime { consumer(maxAttempts = 3).receive().next() }
            .expectErrorSatisfies { assertSame(cause, it) }
            .verify()

        verify(exactly = 1) { handler.handle(RECORD) }
        verify(exactly = 1) { transactionManager.abort<Void>() }
        verify(exactly = 0) { transactionManager.commit<Void>() }
    }

    @ParameterizedTest
    @MethodSource("fatalProducerFailures")
    fun `fatal producer send failure closes sender without attempting abort`(cause: KafkaException) {
        arrangeBatch()
        every { handler.handle(RECORD) } returns Mono.error(cause)
        every { transactionManager.commit<Void>() } returns Mono.empty()
        every { transactionManager.abort<Void>() } returns Mono.empty()

        StepVerifier.withVirtualTime { consumer(maxAttempts = 3).receive().next() }
            .expectErrorSatisfies { assertSame(cause, it) }
            .verify()

        verify(exactly = 1) { handler.handle(RECORD) }
        verify(exactly = 0) { transactionManager.abort<Void>() }
        verify(exactly = 0) { transactionManager.commit<Void>() }
        verify(exactly = 1) { sender.close() }
    }

    @Test
    fun `commit timeout retries only the same commit operation at 100 and 200 milliseconds`() {
        val attempts = AtomicInteger()
        arrangeBatch()
        every { handler.handle(RECORD) } returns Mono.empty()
        every { transactionManager.commit<Void>() } answers {
            if (attempts.incrementAndGet() < 3) Mono.error(TimeoutException("commit timeout")) else Mono.empty()
        }
        every { transactionManager.abort<Void>() } returns Mono.empty()

        StepVerifier.withVirtualTime { consumer(maxAttempts = 3).receive().next() }
            .thenAwait(Duration.ofMillis(299))
            .expectNoEvent(Duration.ofMillis(1))
            .expectNext(Unit)
            .verifyComplete()

        verify(exactly = 1) { handler.handle(RECORD) }
        verify(exactly = 0) { transactionManager.abort<Void>() }
        verify(exactly = 3) { transactionManager.commit<Void>() }
    }

    @Test
    fun `abort timeout retries only the same abort operation at 100 and 200 milliseconds`() {
        val cause = IllegalStateException("database failure")
        val attempts = AtomicInteger()
        arrangeBatch()
        every { handler.handle(RECORD) } returns Mono.error(cause)
        every { transactionManager.commit<Void>() } returns Mono.empty()
        every { transactionManager.abort<Void>() } answers {
            if (attempts.incrementAndGet() < 3) Mono.error(TimeoutException("abort timeout")) else Mono.empty()
        }

        StepVerifier.withVirtualTime { consumer(maxAttempts = 3).receive().next() }
            .thenAwait(Duration.ofMillis(299))
            .expectNoEvent(Duration.ofMillis(1))
            .expectErrorSatisfies { assertSame(cause, it) }
            .verify()

        verify(exactly = 1) { handler.handle(RECORD) }
        verify(exactly = 3) { transactionManager.abort<Void>() }
        verify(exactly = 0) { transactionManager.commit<Void>() }
    }

    @Test
    fun `commit resolution exhaustion closes sender and is not retried by the outer consumer policy`() {
        val attempts = AtomicInteger()
        arrangeBatch()
        every { handler.handle(RECORD) } answers {
            attempts.incrementAndGet()
            Mono.empty()
        }
        every { transactionManager.commit<Void>() } returns Mono.error(TimeoutException("commit remains unknown"))
        every { transactionManager.abort<Void>() } returns Mono.empty()

        StepVerifier.withVirtualTime { consumer(maxAttempts = 3).receive().next() }
            .thenAwait(Duration.ofMillis(300))
            .expectError(KafkaTransactionResolutionException::class.java)
            .verify()

        assertEquals(1, attempts.get())
        verify(exactly = 3) { transactionManager.commit<Void>() }
        verify(exactly = 0) { transactionManager.abort<Void>() }
        verify(exactly = 1) { sender.close() }
    }

    @Test
    fun `resolution cleanup failure is suppressed without replacing its terminal marker`() {
        val closeFailure = IllegalStateException("sender close failure")
        arrangeBatch()
        every { handler.handle(RECORD) } returns Mono.empty()
        every { transactionManager.commit<Void>() } returns Mono.error(TimeoutException("commit remains unknown"))
        every { transactionManager.abort<Void>() } returns Mono.empty()
        every { sender.close() } throws closeFailure

        StepVerifier.withVirtualTime { consumer(maxAttempts = 3).receive().next() }
            .thenAwait(Duration.ofMillis(300))
            .expectErrorSatisfies { failure ->
                assertEquals(KafkaTransactionOperation.COMMIT, (failure as KafkaTransactionResolutionException).operation)
                assertEquals(listOf(closeFailure), failure.suppressed.toList())
            }
            .verify()

        verify(exactly = 3) { transactionManager.commit<Void>() }
        verify(exactly = 0) { transactionManager.abort<Void>() }
        verify(exactly = 1) { sender.close() }
    }

    @Test
    fun `start is idempotent and close cancels the active receiver subscription`() {
        val cancelled = AtomicBoolean()
        every { sender.transactionManager() } returns transactionManager
        every { receiver.receiveExactlyOnce(transactionManager) } returns
            Flux.never<Flux<ConsumerRecord<String, String>>>()
                .doOnCancel { cancelled.set(true) }
        val consumer = consumer(maxAttempts = 3)

        consumer.start()
        consumer.start()
        consumer.close()

        verify(exactly = 1) { receiver.receiveExactlyOnce(transactionManager) }
        assertEquals(true, cancelled.get())
    }

    @Test
    fun `terminal start failure closes sender invokes the failure boundary and clears subscription`() {
        val terminalFailures = AtomicInteger()
        val cause = KafkaException("fatal transaction failure")
        every { sender.transactionManager() } returns transactionManager
        every { receiver.receiveExactlyOnce(transactionManager) } returns Flux.just(Flux.just(RECORD))
        every { handler.handle(RECORD) } returns Mono.error(cause)
        every { transactionManager.abort<Void>() } returns Mono.empty()
        every { transactionManager.commit<Void>() } returns Mono.empty()
        val consumer = consumer(
            maxAttempts = 3,
            terminalFailureHandler = ConsumerTerminalFailureHandler { failure ->
                assertSame(cause, failure)
                terminalFailures.incrementAndGet()
            },
        )

        consumer.start()
        consumer.start()

        assertEquals(2, terminalFailures.get())
        verify(exactly = 2) { receiver.receiveExactlyOnce(transactionManager) }
        verify(exactly = 1) { sender.close() }
    }

    @Test
    fun `close cancels an active transaction before closing its sender`() {
        val shutdownOrder = mutableListOf<String>()
        every { sender.transactionManager() } returns transactionManager
        every { receiver.receiveExactlyOnce(transactionManager) } returns Flux.just(
            Flux.never<ConsumerRecord<String, String>>()
                .doOnCancel { shutdownOrder += "consumer-cancel" },
        )
        every { sender.close() } answers { shutdownOrder += "sender-close" }
        val consumer = consumer(maxAttempts = 3)

        consumer.start()
        consumer.close()

        assertEquals(listOf("consumer-cancel", "sender-close"), shutdownOrder)
    }

    @Test
    fun `graceful stop rejects a new batch while draining and committing the active batch before sender close`() {
        val activeBatchRelease = Sinks.one<Void>()
        val receiverCancelled = AtomicBoolean()
        val stopCompleted = CountDownLatch(1)
        val secondRecord = ConsumerRecord("reactive-messages", 0, 5L, "customer-2", "{}")
        every { sender.transactionManager() } returns transactionManager
        every { receiver.receiveExactlyOnce(transactionManager) } returns Flux.just(
            Flux.just(RECORD),
            Flux.just(secondRecord),
        ).doOnCancel { receiverCancelled.set(true) }
        every { handler.handle(RECORD) } returns activeBatchRelease.asMono()
        every { handler.handle(secondRecord) } returns Mono.empty()
        every { transactionManager.commit<Void>() } returns Mono.empty()
        every { transactionManager.abort<Void>() } returns Mono.empty()
        val consumer = consumer(maxAttempts = 3)

        consumer.start()
        assertTrue(consumer.isRunning)
        consumer.stop { stopCompleted.countDown() }

        assertTrue(receiverCancelled.get())
        assertEquals(1L, stopCompleted.count)
        verify(exactly = 0) { handler.handle(secondRecord) }
        verify(exactly = 0) { sender.close() }
        activeBatchRelease.tryEmitEmpty()

        assertTrue(stopCompleted.await(2, TimeUnit.SECONDS))
        assertFalse(consumer.isRunning)
        verify(exactly = 1) { handler.handle(RECORD) }
        verify(exactly = 0) { handler.handle(secondRecord) }
        verify(exactly = 1) { transactionManager.commit<Void>() }
        verify(exactly = 0) { transactionManager.abort<Void>() }
        verify(exactly = 1) { sender.close() }
    }

    @Test
    fun `graceful stop aborts an active batch that finishes with processing failure before sender close`() {
        val activeBatchResult = Sinks.one<Void>()
        val stopCompleted = CountDownLatch(1)
        val terminalBoundary = CountDownLatch(1)
        val cause = IllegalStateException("active processing failure")
        every { sender.transactionManager() } returns transactionManager
        every { receiver.receiveExactlyOnce(transactionManager) } returns Flux.just(Flux.just(RECORD)).concatWith(Flux.never())
        every { handler.handle(RECORD) } returns activeBatchResult.asMono()
        every { transactionManager.commit<Void>() } returns Mono.empty()
        every { transactionManager.abort<Void>() } returns Mono.empty()
        val consumer = consumer(
            maxAttempts = 3,
            terminalFailureHandler = ConsumerTerminalFailureHandler { failure ->
                assertSame(cause, failure)
                terminalBoundary.countDown()
            },
        )

        consumer.start()
        consumer.stop { stopCompleted.countDown() }
        activeBatchResult.tryEmitError(cause)

        assertTrue(stopCompleted.await(2, TimeUnit.SECONDS))
        assertTrue(terminalBoundary.await(2, TimeUnit.SECONDS))
        verify(exactly = 1) { transactionManager.abort<Void>() }
        verify(exactly = 0) { transactionManager.commit<Void>() }
        verify(exactly = 1) { sender.close() }
    }

    @Test
    fun `graceful stop resolves commit timeout by retrying only commit before sender close`() {
        val activeBatchRelease = Sinks.one<Void>()
        val stopCompleted = CountDownLatch(1)
        val commitAttempts = AtomicInteger()
        every { sender.transactionManager() } returns transactionManager
        every { receiver.receiveExactlyOnce(transactionManager) } returns Flux.just(Flux.just(RECORD)).concatWith(Flux.never())
        every { handler.handle(RECORD) } returns activeBatchRelease.asMono()
        every { transactionManager.commit<Void>() } answers {
            if (commitAttempts.incrementAndGet() < 3) Mono.error(TimeoutException("commit timeout")) else Mono.empty()
        }
        every { transactionManager.abort<Void>() } returns Mono.empty()
        val consumer = consumer(maxAttempts = 3)

        consumer.start()
        consumer.stop { stopCompleted.countDown() }
        activeBatchRelease.tryEmitEmpty()

        assertTrue(stopCompleted.await(2, TimeUnit.SECONDS))
        verify(exactly = 3) { transactionManager.commit<Void>() }
        verify(exactly = 0) { transactionManager.abort<Void>() }
        verify(exactly = 1) { sender.close() }
    }

    @Test
    fun `graceful drain deadline cancels a never ending active batch then closes sender and completes callback once`() {
        val virtualTime = VirtualTimeScheduler.create()
        val handlerCancelled = AtomicBoolean()
        val callbackCount = AtomicInteger()
        every { sender.transactionManager() } returns transactionManager
        every { receiver.receiveExactlyOnce(transactionManager) } returns Flux.just(Flux.just(RECORD)).concatWith(Flux.never())
        every { handler.handle(RECORD) } returns Mono.never<Void>().doOnCancel { handlerCancelled.set(true) }
        every { transactionManager.commit<Void>() } returns Mono.empty()
        every { transactionManager.abort<Void>() } returns Mono.empty()
        val consumer = consumer(
            maxAttempts = 3,
            shutdownDrainTimeout = Duration.ofMillis(100),
            shutdownCleanupTimeout = Duration.ofMillis(50),
            shutdownTimeoutScheduler = virtualTime,
        )

        consumer.start()
        consumer.stop { callbackCount.incrementAndGet() }

        virtualTime.advanceTimeBy(Duration.ofMillis(99))
        assertFalse(handlerCancelled.get())
        assertEquals(0, callbackCount.get())
        verify(exactly = 0) { sender.close() }

        virtualTime.advanceTimeBy(Duration.ofMillis(1))
        assertTrue(handlerCancelled.get())
        assertEquals(1, callbackCount.get())
        verify(exactly = 1) { sender.close() }

        virtualTime.advanceTimeBy(Duration.ofSeconds(1))
        assertEquals(1, callbackCount.get())
    }

    private fun arrangeBatch() {
        every { sender.transactionManager() } returns transactionManager
        every { receiver.receiveExactlyOnce(transactionManager) } answers {
            Flux.just(Flux.just(RECORD))
        }
    }

    private fun consumer(
        maxAttempts: Long,
        terminalFailureHandler: ConsumerTerminalFailureHandler = ConsumerTerminalFailureHandler {},
        shutdownDrainTimeout: Duration = Duration.ofSeconds(35),
        shutdownCleanupTimeout: Duration = Duration.ofSeconds(5),
        shutdownTimeoutScheduler: reactor.core.scheduler.Scheduler = Schedulers.parallel(),
    ) = ReactiveMessageConsumer(
        receiver = receiver,
        sender = sender,
        handler = handler,
        retryPolicy = ConsumerRetryPolicy(maxAttempts, Duration.ofMillis(100), Duration.ofSeconds(2)),
        terminalFailureHandler = terminalFailureHandler,
        cleanupScheduler = Schedulers.immediate(),
        shutdownDrainTimeout = shutdownDrainTimeout,
        shutdownCleanupTimeout = shutdownCleanupTimeout,
        shutdownTimeoutScheduler = shutdownTimeoutScheduler,
    )

    private companion object {
        val RECORD = ConsumerRecord("reactive-messages", 0, 4L, "customer-1", "{}")

        @JvmStatic
        fun fatalProducerFailures(): Stream<KafkaException> = Stream.of(
            ProducerFencedException("fenced"),
            TransactionalIdAuthorizationException("unauthorized"),
            UnsupportedVersionException("unsupported"),
            OutOfOrderSequenceException("out of order"),
            InvalidProducerEpochException("invalid epoch"),
        )
    }
}
