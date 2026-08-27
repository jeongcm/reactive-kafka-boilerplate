package org.example.reactivekafka.adapter.input.kafka

import org.slf4j.LoggerFactory
import reactor.core.publisher.Mono
import reactor.core.scheduler.Scheduler
import reactor.core.scheduler.Schedulers
import reactor.kafka.sender.KafkaSender

/** blocking인 Reactor Kafka Sender 종료를 전용 scheduler에서 한 번만 실행하고 그 결과를 공유한다. */
class KafkaSenderCleanup(
    private val sender: KafkaSender<String, String>,
    private val blockingScheduler: Scheduler = Schedulers.boundedElastic(),
    lifecycleTimeout: java.time.Duration = java.time.Duration.ofSeconds(5),
    timeoutScheduler: Scheduler = Schedulers.parallel(),
) {
    private val logger = LoggerFactory.getLogger(javaClass)
    private val cleanup: Mono<Void> = Mono.fromRunnable<Void>(sender::close)
        .subscribeOn(blockingScheduler)
        .cache()
    private val lifecycleCleanup: Mono<Void> = cleanup
        .timeout(lifecycleTimeout, timeoutScheduler)
        .doOnError { failure ->
            logger.error(
                "Kafka sender cleanup exceeded lifecycle budget or failed: failureType={}",
                failure.javaClass.name,
            )
        }
        .onErrorResume { Mono.empty() }
        .cache()

    /** 실제 Sender close가 끝난 뒤에만 완료되며 동시 구독자는 같은 종료 결과를 공유한다. */
    fun close(): Mono<Void> = cleanup

    /** cleanup을 기다린 뒤 원래 terminal 오류를 유지하고 close 실패가 있으면 suppressed로 보존한다. */
    fun <T> thenError(terminalFailure: Throwable): Mono<T> = close()
        .onErrorResume { closeFailure ->
            suppressOnce(terminalFailure, closeFailure)
            Mono.empty()
        }
        .then(Mono.error(terminalFailure))

    /** graceful lifecycle 종료에서 close 실패를 기록하고 Spring stop callback이 진행되도록 완료 신호로 바꾼다. */
    fun closeForLifecycle(): Mono<Void> = lifecycleCleanup

    /** Spring destroy에서는 cleanup을 기다리되 Reactor non-blocking thread에서는 비동기로 위임한다. */
    fun await() {
        val lifecycleCleanup = closeForLifecycle()
        if (Schedulers.isInNonBlockingThread()) {
            lifecycleCleanup.subscribe()
        } else {
            lifecycleCleanup.block()
        }
    }

    private fun suppressOnce(terminalFailure: Throwable, closeFailure: Throwable) {
        if (terminalFailure === closeFailure) return
        if (terminalFailure.suppressed.none { suppressed -> suppressed === closeFailure }) {
            terminalFailure.addSuppressed(closeFailure)
        }
    }
}
