package org.example.reactivekafka.adapter.input.kafka

import org.apache.kafka.common.errors.AuthorizationException
import org.apache.kafka.common.errors.InvalidProducerEpochException
import org.apache.kafka.common.errors.OutOfOrderSequenceException
import org.apache.kafka.common.errors.ProducerFencedException
import org.apache.kafka.common.errors.UnsupportedVersionException

/** 트랜잭션을 abort하지 말고 Producer를 닫아야 하는 Kafka fatal 오류를 분류한다. */
object KafkaProducerFailureClassifier {
    /** cause chain에 close-only producer 오류가 있으면 true를 반환한다. */
    fun isFatal(failure: Throwable): Boolean = generateSequence(failure) { current -> current.cause }
        .any { cause ->
            cause is ProducerFencedException ||
                cause is AuthorizationException ||
                cause is UnsupportedVersionException ||
                cause is OutOfOrderSequenceException ||
                cause is InvalidProducerEpochException
        }
}
