package org.example.reactivekafka.adapter.input.kafka

import org.apache.kafka.common.errors.InterruptException
import org.apache.kafka.common.errors.TimeoutException
import reactor.core.publisher.Mono
import reactor.kafka.sender.TransactionManager
import reactor.util.retry.Retry
import java.time.Duration

/** Kafka 트랜잭션의 commit 또는 abort 한 방향만 제한 횟수로 확정한다. */
class KafkaTransactionResolver(
    private val senderCleanup: KafkaSenderCleanup,
    private val maxAttempts: Long = 3,
    private val initialBackoff: Duration = Duration.ofMillis(100),
    private val maxBackoff: Duration = Duration.ofMillis(200),
) {
    init {
        require(maxAttempts > 0) { "Kafka transaction resolution attempts must be positive" }
    }

    /** commit 결과가 불명확하면 같은 commit만 재시도하며 abort로 전환하지 않는다. */
    fun commit(transactionManager: TransactionManager): Mono<Void> =
        resolve(KafkaTransactionOperation.COMMIT) { transactionManager.commit() }

    /** abort 결과가 불명확하면 같은 abort만 재시도하며 commit으로 전환하지 않는다. */
    fun abort(transactionManager: TransactionManager): Mono<Void> =
        resolve(KafkaTransactionOperation.ABORT) { transactionManager.abort() }

    private fun resolve(
        operation: KafkaTransactionOperation,
        action: () -> Mono<Void>,
    ): Mono<Void> = Mono.defer(action)
        .retryWhen(
            Retry.backoff(maxAttempts - 1, initialBackoff)
                .maxBackoff(maxBackoff)
                .jitter(0.0)
                .filter(::isResolutionRetriable)
                .onRetryExhaustedThrow { _, signal -> signal.failure() },
        )
        .onErrorMap { failure -> KafkaTransactionResolutionException(operation, failure) }
        .onErrorResume { failure -> senderCleanup.thenError(failure) }

    private fun isResolutionRetriable(failure: Throwable): Boolean =
        failure is TimeoutException || failure is InterruptException
}

/** 확정 중이던 Kafka 트랜잭션 방향을 나타낸다. */
enum class KafkaTransactionOperation {
    COMMIT,
    ABORT,
}

/** commit/abort의 결과를 안전하게 확정할 수 없어 consumer를 종료해야 함을 나타낸다. */
class KafkaTransactionResolutionException(
    val operation: KafkaTransactionOperation,
    cause: Throwable,
) : RuntimeException("Kafka transaction $operation resolution failed", cause)
