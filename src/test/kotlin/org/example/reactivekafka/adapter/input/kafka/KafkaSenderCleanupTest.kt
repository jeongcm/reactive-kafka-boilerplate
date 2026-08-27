package org.example.reactivekafka.adapter.input.kafka

import io.mockk.every
import io.mockk.mockk
import io.mockk.verify
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import reactor.core.scheduler.Schedulers
import reactor.kafka.sender.KafkaSender
import reactor.test.StepVerifier
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference

class KafkaSenderCleanupTest {
    private val sender = mockk<KafkaSender<String, String>>(relaxUnitFun = true)
    private val closeScheduler = Schedulers.newBoundedElastic(1, 10, "test-kafka-close")

    @AfterEach
    fun disposeScheduler() {
        closeScheduler.dispose()
    }

    @Test
    fun `concurrent cleanup subscribers share one close and do not complete before close succeeds`() {
        val closeStarted = CountDownLatch(1)
        val allowClose = CountDownLatch(1)
        val completed = AtomicInteger()
        val closeThread = AtomicReference<String>()
        every { sender.close() } answers {
            closeThread.set(Thread.currentThread().name)
            closeStarted.countDown()
            assertTrue(allowClose.await(5, TimeUnit.SECONDS))
        }
        val cleanup = KafkaSenderCleanup(sender, closeScheduler)

        cleanup.close().doOnSuccess { completed.incrementAndGet() }.subscribe()
        cleanup.close().doOnSuccess { completed.incrementAndGet() }.subscribe()

        assertTrue(closeStarted.await(5, TimeUnit.SECONDS))
        assertEquals(0, completed.get())
        allowClose.countDown()
        awaitCount(completed, 2)
        assertTrue(closeThread.get().contains("test-kafka-close"))
        verify(exactly = 1) { sender.close() }
    }

    @Test
    fun `cleanup failure is suppressed on terminal failure without replacing it and close remains cached`() {
        val terminal = IllegalStateException("consumer terminal failure")
        val closeFailure = IllegalArgumentException("sender close failure")
        every { sender.close() } throws closeFailure
        val cleanup = KafkaSenderCleanup(sender, closeScheduler)

        StepVerifier.create(cleanup.thenError<Void>(terminal))
            .expectErrorSatisfies { failure ->
                assertSame(terminal, failure)
                assertEquals(listOf(closeFailure), failure.suppressed.toList())
            }
            .verify()

        val secondTerminal = IllegalStateException("second terminal observer")
        StepVerifier.create(cleanup.thenError<Void>(secondTerminal))
            .expectErrorSatisfies { failure ->
                assertSame(secondTerminal, failure)
                assertEquals(listOf(closeFailure), failure.suppressed.toList())
            }
            .verify()
        verify(exactly = 1) { sender.close() }
    }

    @Test
    fun `lifecycle await never blocks a Reactor non blocking caller and still completes cleanup`() {
        val senderScheduler = Schedulers.newSingle("test-sender-scheduler")
        val closeCompleted = CountDownLatch(1)
        val awaitReturned = CountDownLatch(1)
        val lifecycleFailure = AtomicReference<Throwable>()
        val closeThread = AtomicReference<String>()
        every { sender.close() } answers {
            closeThread.set(Thread.currentThread().name)
            closeCompleted.countDown()
        }
        val cleanup = KafkaSenderCleanup(sender, closeScheduler)
        try {
            senderScheduler.schedule {
                runCatching(cleanup::await)
                    .onFailure(lifecycleFailure::set)
                awaitReturned.countDown()
            }

            assertTrue(awaitReturned.await(5, TimeUnit.SECONDS))
            assertTrue(closeCompleted.await(5, TimeUnit.SECONDS))
            assertNull(lifecycleFailure.get())
            assertTrue(closeThread.get().contains("test-kafka-close"))
        } finally {
            senderScheduler.dispose()
        }
    }

    @Test
    fun `slow blocking sender close cannot hold lifecycle callback or later destroy await past cleanup budget`() {
        val closeStarted = CountDownLatch(1)
        val allowClose = CountDownLatch(1)
        val closeReturned = AtomicReference(false)
        val lifecycleCompleted = CountDownLatch(1)
        val destroyReturned = CountDownLatch(1)
        every { sender.close() } answers {
            closeStarted.countDown()
            assertTrue(allowClose.await(5, TimeUnit.SECONDS))
            closeReturned.set(true)
        }
        val cleanup = KafkaSenderCleanup(
            sender = sender,
            blockingScheduler = closeScheduler,
            lifecycleTimeout = Duration.ofMillis(50),
            timeoutScheduler = Schedulers.parallel(),
        )
        try {
            cleanup.closeForLifecycle()
                .doOnSuccess { lifecycleCompleted.countDown() }
                .subscribe()

            assertTrue(closeStarted.await(1, TimeUnit.SECONDS))
            assertTrue(lifecycleCompleted.await(500, TimeUnit.MILLISECONDS))
            assertFalse(closeReturned.get())

            Thread {
                cleanup.await()
                destroyReturned.countDown()
            }.start()
            assertTrue(destroyReturned.await(200, TimeUnit.MILLISECONDS))
            verify(exactly = 1) { sender.close() }
        } finally {
            allowClose.countDown()
        }
    }

    private fun awaitCount(count: AtomicInteger, expected: Int) {
        val deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos()
        while (count.get() != expected && System.nanoTime() < deadline) {
            Thread.onSpinWait()
        }
        assertEquals(expected, count.get())
    }
}
