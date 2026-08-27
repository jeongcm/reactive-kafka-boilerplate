package org.example.reactivekafka.adapter.input.kafka

import io.mockk.every
import io.mockk.mockk
import io.mockk.verify
import org.apache.kafka.common.errors.InterruptException
import org.apache.kafka.common.errors.InvalidProducerEpochException
import org.apache.kafka.common.errors.OutOfOrderSequenceException
import org.apache.kafka.common.errors.ProducerFencedException
import org.apache.kafka.common.errors.TimeoutException
import org.apache.kafka.common.errors.TransactionalIdAuthorizationException
import org.apache.kafka.common.errors.UnsupportedVersionException
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.Arguments
import org.junit.jupiter.params.provider.MethodSource
import reactor.core.publisher.Mono
import reactor.core.scheduler.Schedulers
import reactor.kafka.sender.KafkaSender
import reactor.kafka.sender.TransactionManager
import reactor.test.StepVerifier
import java.time.Duration
import java.util.concurrent.atomic.AtomicInteger
import java.util.stream.Stream

class KafkaTransactionResolverTest {
    private val transactionManager = mockk<TransactionManager>()
    private val sender = mockk<KafkaSender<String, String>>(relaxUnitFun = true)
    private val closeCount = AtomicInteger()
    private val senderCleanup = KafkaSenderCleanup(sender, Schedulers.immediate())
    private val resolver = KafkaTransactionResolver(senderCleanup)

    init {
        every { sender.close() } answers {
            closeCount.incrementAndGet()
            Unit
        }
    }

    @ParameterizedTest
    @MethodSource("resolutionOperations")
    fun `timeout and interrupt retry only the selected resolution operation`(
        operation: KafkaTransactionOperation,
        firstFailure: RuntimeException,
    ) {
        val attempts = AtomicInteger()
        every { transactionManager.commit<Void>() } answers {
            if (operation == KafkaTransactionOperation.COMMIT && attempts.incrementAndGet() < 3) {
                Mono.error(firstFailure)
            } else {
                Mono.empty()
            }
        }
        every { transactionManager.abort<Void>() } answers {
            if (operation == KafkaTransactionOperation.ABORT && attempts.incrementAndGet() < 3) {
                Mono.error(firstFailure)
            } else {
                Mono.empty()
            }
        }

        StepVerifier.withVirtualTime { resolve(operation) }
            .thenAwait(Duration.ofMillis(300))
            .verifyComplete()

        assertEquals(3, attempts.get())
        assertEquals(0, closeCount.get())
        verify(exactly = if (operation == KafkaTransactionOperation.COMMIT) 3 else 0) {
            transactionManager.commit<Void>()
        }
        verify(exactly = if (operation == KafkaTransactionOperation.ABORT) 3 else 0) {
            transactionManager.abort<Void>()
        }
    }

    @ParameterizedTest
    @MethodSource("resolutionOperations")
    fun `resolution exhaustion closes sender and exposes a non retriable terminal error`(
        operation: KafkaTransactionOperation,
        failure: RuntimeException,
    ) {
        every { transactionManager.commit<Void>() } returns Mono.error(failure)
        every { transactionManager.abort<Void>() } returns Mono.error(failure)

        StepVerifier.withVirtualTime { resolve(operation) }
            .thenAwait(Duration.ofMillis(300))
            .expectErrorSatisfies { error ->
                val resolutionError = error as KafkaTransactionResolutionException
                assertEquals(operation, resolutionError.operation)
                assertSame(failure, resolutionError.cause)
            }
            .verify()

        assertEquals(1, closeCount.get())
        verify(exactly = if (operation == KafkaTransactionOperation.COMMIT) 3 else 0) {
            transactionManager.commit<Void>()
        }
        verify(exactly = if (operation == KafkaTransactionOperation.ABORT) 3 else 0) {
            transactionManager.abort<Void>()
        }
    }

    @ParameterizedTest
    @MethodSource("fatalResolutionFailures")
    fun `fatal producer errors close sender immediately without changing resolution direction`(
        operation: KafkaTransactionOperation,
        failure: RuntimeException,
    ) {
        every { transactionManager.commit<Void>() } returns Mono.error(failure)
        every { transactionManager.abort<Void>() } returns Mono.error(failure)

        StepVerifier.withVirtualTime { resolve(operation) }
            .expectErrorSatisfies { error ->
                val resolutionError = error as KafkaTransactionResolutionException
                assertEquals(operation, resolutionError.operation)
                assertSame(failure, resolutionError.cause)
            }
            .verify()

        assertEquals(1, closeCount.get())
        verify(exactly = if (operation == KafkaTransactionOperation.COMMIT) 1 else 0) {
            transactionManager.commit<Void>()
        }
        verify(exactly = if (operation == KafkaTransactionOperation.ABORT) 1 else 0) {
            transactionManager.abort<Void>()
        }
    }

    private fun resolve(operation: KafkaTransactionOperation): Mono<Void> = when (operation) {
        KafkaTransactionOperation.COMMIT -> resolver.commit(transactionManager)
        KafkaTransactionOperation.ABORT -> resolver.abort(transactionManager)
    }

    private companion object {
        @JvmStatic
        fun resolutionOperations(): Stream<Arguments> = Stream.of(
            Arguments.of(KafkaTransactionOperation.COMMIT, TimeoutException("commit timeout")),
            Arguments.of(KafkaTransactionOperation.COMMIT, InterruptException("commit interrupted")),
            Arguments.of(KafkaTransactionOperation.ABORT, TimeoutException("abort timeout")),
            Arguments.of(KafkaTransactionOperation.ABORT, InterruptException("abort interrupted")),
        )

        @JvmStatic
        fun fatalResolutionFailures(): Stream<Arguments> {
            val failures = listOf(
                ProducerFencedException("fenced"),
                TransactionalIdAuthorizationException("unauthorized"),
                UnsupportedVersionException("unsupported"),
                OutOfOrderSequenceException("out of order"),
                InvalidProducerEpochException("invalid epoch"),
            )
            return KafkaTransactionOperation.entries
                .flatMap { operation -> failures.map { failure -> Arguments.of(operation, failure) } }
                .stream()
        }
    }
}
