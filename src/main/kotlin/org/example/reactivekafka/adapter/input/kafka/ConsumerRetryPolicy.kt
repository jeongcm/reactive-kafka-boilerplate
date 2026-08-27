package org.example.reactivekafka.adapter.input.kafka

import io.r2dbc.spi.R2dbcTransientException
import org.apache.kafka.common.KafkaException
import org.apache.kafka.common.errors.RetriableException
import org.slf4j.LoggerFactory
import reactor.util.retry.Retry
import java.time.Duration

/**
 * R2DBC와 Kafka의 명시적인 일시 오류만 유한 지수 backoff로 재시도하는 소비 정책이다.
 * [maxAttempts]는 최초 실행을 포함한 총 시도 횟수이므로 기본 3회는 100ms, 200ms 두 번만 대기한다.
 */
class ConsumerRetryPolicy(
    private val maxAttempts: Long,
    private val initialBackoff: Duration,
    private val maxBackoff: Duration,
) {
    private val logger = LoggerFactory.getLogger(javaClass)

    init {
        require(maxAttempts > 0) { "Consumer retry max attempts must be positive" }
        require(!initialBackoff.isZero && !initialBackoff.isNegative) {
            "Consumer retry initial backoff must be positive"
        }
        require(!maxBackoff.isZero && !maxBackoff.isNegative) {
            "Consumer retry max backoff must be positive"
        }
        require(initialBackoff <= maxBackoff) {
            "Consumer retry initial backoff must not exceed max backoff"
        }
    }

    /** 성공 batch가 나오면 횟수를 초기화하고, fatal 오류는 즉시 통과시키는 Reactor retry 명세를 만든다. */
    fun retrySpec(): Retry = Retry.backoff(maxAttempts - 1, initialBackoff)
        .maxBackoff(maxBackoff)
        .jitter(0.0)
        .transientErrors(true)
        .filter(::isTransient)
        .doBeforeRetry { signal ->
            logger.warn(
                "Kafka consumer transaction retry: attempt={}, failureType={}",
                signal.totalRetriesInARow() + 2,
                signal.failure().javaClass.name,
            )
        }
        .onRetryExhaustedThrow { _, signal -> signal.failure() }

    private fun isTransient(error: Throwable): Boolean {
        val causes = generateSequence(error) { current -> current.cause }.toList()
        if (causes.any { it is KafkaTransactionResolutionException }) return false
        if (KafkaProducerFailureClassifier.isFatal(error)) return false
        if (causes.filterIsInstance<KafkaException>().any { it !is RetriableException }) return false
        return causes.any { it is RetriableException || it is R2dbcTransientException }
    }
}
