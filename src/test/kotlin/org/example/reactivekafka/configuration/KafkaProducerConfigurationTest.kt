package org.example.reactivekafka.configuration

import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.common.serialization.StringSerializer
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test

class KafkaProducerConfigurationTest {
    @Test
    fun `producer options retain external endpoints and enforce serialization safety invariants`() {
        val options = KafkaProducerConfiguration().senderOptions(
            KafkaProducerProperties("desktop:9092", "messages", "test-client"),
        )

        val producerProperties = options.producerProperties()
        assertEquals("desktop:9092", producerProperties[ProducerConfig.BOOTSTRAP_SERVERS_CONFIG])
        assertEquals("test-client", producerProperties[ProducerConfig.CLIENT_ID_CONFIG])
        assertEquals(StringSerializer::class.java, producerProperties[ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG])
        assertEquals(StringSerializer::class.java, producerProperties[ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG])
        assertEquals("all", producerProperties[ProducerConfig.ACKS_CONFIG])
        assertEquals(true, producerProperties[ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG])
    }

    @Test
    fun `blank bootstrap servers are rejected without echoing the value`() {
        val error = assertThrows(IllegalArgumentException::class.java) {
            KafkaProducerProperties(" ", "messages", "test-client")
        }

        assertEquals("Kafka bootstrap servers must not be blank", error.message)
    }

    @Test
    fun `blank topic is rejected without echoing the value`() {
        val error = assertThrows(IllegalArgumentException::class.java) {
            KafkaProducerProperties("desktop:9092", " ", "test-client")
        }

        assertEquals("Kafka topic must not be blank", error.message)
    }

    @Test
    fun `blank client id is rejected without echoing the value`() {
        val error = assertThrows(IllegalArgumentException::class.java) {
            KafkaProducerProperties("desktop:9092", "messages", " ")
        }

        assertEquals("Kafka client ID must not be blank", error.message)
    }
}
