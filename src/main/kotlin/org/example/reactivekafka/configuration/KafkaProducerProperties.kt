package org.example.reactivekafka.configuration

import org.springframework.boot.context.properties.ConfigurationProperties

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
