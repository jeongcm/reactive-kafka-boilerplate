package org.example.reactivekafka.configuration

import org.springframework.boot.context.properties.ConfigurationProperties
import java.time.Duration

/** Reactor Kafka 저장 소비자의 Topic, 그룹, 트랜잭션 ID와 유한 재시도 값을 바인딩한다. */
@ConfigurationProperties("app.consumer")
data class KafkaConsumerProperties(
    val enabled: Boolean = false,
    val bootstrapServers: String = "localhost:9092",
    val inputTopic: String = "reactive-messages",
    val persistedTopic: String = "db.message",
    val dltTopic: String = "reactive-messages.DLT",
    val groupId: String = "reactive-kafka-mysql-writer",
    val clientId: String = "reactive-kafka-consumer",
    val transactionalId: String = "",
    val retryMaxAttempts: Long = 3,
    val retryInitialBackoff: Duration = Duration.ofMillis(100),
    val retryMaxBackoff: Duration = Duration.ofSeconds(2),
    val shutdownDrainTimeout: Duration = Duration.ofSeconds(35),
    val shutdownCleanupTimeout: Duration = Duration.ofSeconds(5),
    val shutdownPhaseTimeout: Duration = Duration.ofSeconds(45),
) {
    init {
        require(retryMaxAttempts > 0) { "Consumer retry max attempts must be positive" }
        require(bootstrapServers.isNotBlank()) { "Consumer Kafka bootstrap servers must not be blank" }
        require(inputTopic.isNotBlank()) { "Consumer input topic must not be blank" }
        require(persistedTopic.isNotBlank()) { "Consumer persisted topic must not be blank" }
        require(dltTopic.isNotBlank()) { "Consumer DLT topic must not be blank" }
        require(groupId.isNotBlank()) { "Consumer group ID must not be blank" }
        require(clientId.isNotBlank()) { "Consumer client ID must not be blank" }
        if (enabled) {
            require(transactionalId.isNotBlank()) { "Enabled consumer transactional ID must not be blank" }
        }
        require(setOf(inputTopic, persistedTopic, dltTopic).size == 3) {
            "Consumer input, persisted, and DLT topics must be distinct"
        }
        require(!retryInitialBackoff.isZero && !retryInitialBackoff.isNegative) {
            "Consumer retry initial backoff must be positive"
        }
        require(!retryMaxBackoff.isZero && !retryMaxBackoff.isNegative) {
            "Consumer retry max backoff must be positive"
        }
        require(retryInitialBackoff <= retryMaxBackoff) {
            "Consumer retry initial backoff must not exceed max backoff"
        }
        require(!shutdownDrainTimeout.isZero && !shutdownDrainTimeout.isNegative) {
            "Consumer shutdown drain timeout must be positive"
        }
        require(!shutdownCleanupTimeout.isZero && !shutdownCleanupTimeout.isNegative) {
            "Consumer shutdown cleanup timeout must be positive"
        }
        require(!shutdownPhaseTimeout.isZero && !shutdownPhaseTimeout.isNegative) {
            "Spring lifecycle phase timeout must be positive"
        }
        require(shutdownDrainTimeout.plus(shutdownCleanupTimeout) < shutdownPhaseTimeout) {
            "Consumer shutdown budgets must be less than Spring lifecycle phase timeout"
        }
    }
}
