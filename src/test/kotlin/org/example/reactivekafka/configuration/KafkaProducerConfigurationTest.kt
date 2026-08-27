package org.example.reactivekafka.configuration

import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.common.serialization.StringSerializer
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test
import org.springframework.context.annotation.AnnotationConfigApplicationContext
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.core.env.MapPropertySource
import reactor.kafka.sender.SenderOptions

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

    @Test
    fun `HTTP producer sender keeps its own options when consumer transactional options coexist`() {
        AnnotationConfigApplicationContext().use { context ->
            context.environment.propertySources.addFirst(
                MapPropertySource(
                    "producer-test",
                    mapOf(
                        "app.kafka.producer.bootstrap-servers" to "localhost:9092",
                        "app.kafka.producer.topic" to "reactive-messages",
                        "app.kafka.producer.client-id" to "http-producer",
                    ),
                ),
            )
            context.register(KafkaProducerConfiguration::class.java, AdditionalSenderOptions::class.java)

            context.refresh()

            assertNotNull(context.getBean("kafkaSender", reactor.kafka.sender.KafkaSender::class.java))
        }
    }

    @Configuration(proxyBeanMethods = false)
    class AdditionalSenderOptions {
        @Bean("consumerSenderOptions")
        fun consumerSenderOptions(): SenderOptions<String, String> = SenderOptions.create(
            mapOf(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG to "localhost:9092",
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG to StringSerializer::class.java,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG to StringSerializer::class.java,
                ProducerConfig.TRANSACTIONAL_ID_CONFIG to "consumer-transaction",
            ),
        )
    }
}
