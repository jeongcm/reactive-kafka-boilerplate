package org.example.reactivekafka.adapter.input.kafka

import org.slf4j.LoggerFactory
import org.springframework.context.SmartLifecycle
import reactor.core.publisher.BaseSubscriber
import reactor.core.Disposable
import reactor.core.publisher.Flux
import reactor.core.publisher.Mono
import reactor.core.publisher.Sinks
import reactor.core.scheduler.Scheduler
import reactor.core.scheduler.Schedulers
import reactor.kafka.receiver.KafkaReceiver
import reactor.kafka.sender.KafkaSender
import reactor.kafka.sender.TransactionManager
import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.atomic.AtomicBoolean

/**
 * `receiveExactlyOnce` batch를 순차 처리하고 결과 발행과 입력 offset을 같은 Kafka 트랜잭션으로 확정한다.
 * 처리·offset enlist 실패는 abort 뒤 transient 오류만 재구독하고, commit 실패는 abort로 전환하지 않고 같은 commit을
 * 제한적으로 재시도한다. graceful stop은 새 batch 수신을 끊고 현재 batch의 commit/abort 해석 뒤 Sender를 닫으며,
 * 트랜잭션 해석 실패와 fatal 오류는 Sender와 애플리케이션 생명주기를 종료한다.
 */
class ReactiveMessageConsumer(
    private val receiver: KafkaReceiver<String, String>,
    private val sender: KafkaSender<String, String>,
    private val handler: ConsumedRecordHandler,
    private val retryPolicy: ConsumerRetryPolicy,
    private val terminalFailureHandler: ConsumerTerminalFailureHandler = ConsumerTerminalFailureHandler {},
    cleanupScheduler: Scheduler = Schedulers.boundedElastic(),
    private val shutdownDrainTimeout: java.time.Duration = java.time.Duration.ofSeconds(35),
    shutdownCleanupTimeout: java.time.Duration = java.time.Duration.ofSeconds(5),
    private val shutdownTimeoutScheduler: Scheduler = Schedulers.parallel(),
) : SmartLifecycle, AutoCloseable {
    private val logger = LoggerFactory.getLogger(javaClass)
    private val subscription = AtomicReference<Disposable?>()
    private val termination = AtomicReference<Sinks.One<Void>?>()
    private val running = AtomicBoolean()
    private val stopping = AtomicBoolean()
    private val stopSignal = Sinks.one<Void>()
    private val senderCleanup = KafkaSenderCleanup(
        sender,
        cleanupScheduler,
        shutdownCleanupTimeout,
        shutdownTimeoutScheduler,
    )
    private val transactionResolver = KafkaTransactionResolver(senderCleanup)
    private val gracefulShutdown: Mono<Void> = Mono.defer {
        stopping.set(true)
        stopSignal.tryEmitEmpty()
        val drain = termination.get()?.asMono()
            ?.timeout(shutdownDrainTimeout, shutdownTimeoutScheduler)
            ?.onErrorResume(java.util.concurrent.TimeoutException::class.java) {
                logger.warn(
                    "Kafka consumer drain deadline exceeded; cancelling active subscription: timeoutMs={}",
                    shutdownDrainTimeout.toMillis(),
                )
                subscription.getAndSet(null)?.dispose()
                running.set(false)
                Mono.empty()
            }
            ?: Mono.empty()
        drain
            .then(senderCleanup.closeForLifecycle())
    }.doFinally { running.set(false) }
        .cache()

    /** exactly-once 수신 stream을 만들며 batch별 commit이 끝난 뒤 [Unit]을 방출한다. */
    fun receive(): Flux<Unit> = Flux.defer {
        val transactionManager = sender.transactionManager()
        receiver.receiveExactlyOnce(transactionManager)
            .takeUntilOther(stopSignal.asMono())
            .concatMap({ batch -> executeBatch(batch, transactionManager) }, 0)
    }.retryWhen(retryPolicy.retrySpec())
        .onErrorResume { failure -> senderCleanup.thenError(failure) }

    /** Spring bean 시작 시 소비 stream을 한 번 구독한다. */
    override fun start() {
        if (stopping.get()) return
        val started = object : BaseSubscriber<Unit>() {
            override fun hookOnError(failure: Throwable) {
                logger.error(
                    "Kafka consumer terminated: failureType={}",
                    failure.javaClass.name,
                )
                terminalFailureHandler.handle(failure)
            }
        }
        val streamTermination = Sinks.one<Void>()
        if (!termination.compareAndSet(null, streamTermination)) return
        if (!subscription.compareAndSet(null, started)) {
            termination.compareAndSet(streamTermination, null)
            return
        }
        running.set(true)
        receive()
            .doFinally {
                subscription.compareAndSet(started, null)
                termination.compareAndSet(streamTermination, null)
                running.set(false)
                streamTermination.tryEmitEmpty()
            }
            .subscribe(started)
    }

    /** 새 batch 수신을 중단하고 현재 batch와 Sender cleanup이 끝난 후 Spring callback을 실행한다. */
    override fun stop(callback: Runnable) {
        gracefulShutdown.subscribe(
            {},
            { failure ->
                logger.error(
                    "Kafka consumer graceful stop failed: failureType={}",
                    failure.javaClass.name,
                )
                callback.run()
            },
            callback::run,
        )
    }

    /** 직접 stop 호출에서는 non-blocking thread를 막지 않고 같은 graceful 종료 Mono를 공유한다. */
    override fun stop() {
        if (Schedulers.isInNonBlockingThread()) {
            gracefulShutdown.subscribe()
        } else {
            gracefulShutdown.block()
        }
    }

    /** Spring lifecycle processor가 자동으로 consumer를 시작하도록 한다. */
    override fun isAutoStartup(): Boolean = true

    /** 의존 인프라보다 먼저 수신을 중단하도록 가장 높은 lifecycle phase를 사용한다. */
    override fun getPhase(): Int = Int.MAX_VALUE

    /** 구독이 batch를 받을 수 있는 실행 상태인지 반환한다. */
    override fun isRunning(): Boolean = running.get()

    /** 애플리케이션 종료 시 receiver 구독을 먼저 취소하고 transactional Sender를 닫는다. */
    override fun close() {
        stopping.set(true)
        stopSignal.tryEmitEmpty()
        subscription.getAndSet(null)?.dispose()
        running.set(false)
        senderCleanup.await()
    }

    private fun executeBatch(
        batch: Flux<org.apache.kafka.clients.consumer.ConsumerRecord<String, String>>,
        transactionManager: TransactionManager,
    ): Mono<Unit> = batch
        .concatMap(handler::handle)
        .then()
        .onErrorResume { failure ->
            if (KafkaProducerFailureClassifier.isFatal(failure)) {
                senderCleanup.thenError(failure)
            } else {
                transactionResolver.abort(transactionManager)
                    .then(Mono.error(failure))
            }
        }
        .then(transactionResolver.commit(transactionManager))
        .thenReturn(Unit)
}
