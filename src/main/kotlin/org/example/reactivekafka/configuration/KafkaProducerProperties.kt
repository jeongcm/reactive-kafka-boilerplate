package org.example.reactivekafka.configuration

import org.springframework.boot.context.properties.ConfigurationProperties

/** Kafka 출력 어댑터가 사용할 브로커·토픽·클라이언트 식별자를 바인딩하는 설정 값이다. */
@ConfigurationProperties("app.kafka.producer")
data class KafkaProducerProperties(
    val bootstrapServers: String,
    val topic: String,
    val clientId: String,
) {
    init {
        require(bootstrapServers.isNotBlank()) { "Kafka bootstrap servers must not be blank" }
        require(topic.isNotBlank()) { "Kafka topic must not be blank" }
        require(clientId.isNotBlank()) { "Kafka client ID must not be blank" }
    }
}
