package org.example.reactivekafka.configuration

import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.kafka.common.serialization.StringSerializer
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.Arguments
import org.junit.jupiter.params.provider.MethodSource
import org.springframework.core.io.ClassPathResource
import java.time.Duration
import java.util.stream.Stream

class KafkaConsumerConfigurationTest {
    private val configuration = KafkaConsumerConfiguration()

    @Test
    fun `consumer options disable auto commit and read only committed transaction records`() {
        val properties = KafkaConsumerProperties(
            bootstrapServers = "broker:9092",
            inputTopic = "orders",
            groupId = "mysql-writer",
            clientId = "mysql-writer-client",
        )

        val options = configuration.consumerReceiverOptions(properties)
        val consumerProperties = options.consumerProperties()

        assertEquals("broker:9092", consumerProperties[ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG])
        assertEquals("mysql-writer", consumerProperties[ConsumerConfig.GROUP_ID_CONFIG])
        assertEquals("mysql-writer-client", consumerProperties[ConsumerConfig.CLIENT_ID_CONFIG])
        assertEquals("false", consumerProperties[ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG])
        assertEquals("read_committed", consumerProperties[ConsumerConfig.ISOLATION_LEVEL_CONFIG])
        assertEquals("earliest", consumerProperties[ConsumerConfig.AUTO_OFFSET_RESET_CONFIG])
        assertEquals(StringDeserializer::class.java, consumerProperties[ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG])
        assertEquals(StringDeserializer::class.java, consumerProperties[ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG])
        assertEquals(setOf("orders"), options.subscriptionTopics()!!.toSet())
    }

    @Test
    fun `transactional sender options enable idempotence and identify the consumer transaction`() {
        val properties = KafkaConsumerProperties(
            bootstrapServers = "broker:9092",
            transactionalId = "persist-instance-1",
        )

        val options = configuration.consumerSenderOptions(properties)
        val producerProperties = options.producerProperties()

        assertEquals("broker:9092", producerProperties[ProducerConfig.BOOTSTRAP_SERVERS_CONFIG])
        assertEquals("persist-instance-1", producerProperties[ProducerConfig.TRANSACTIONAL_ID_CONFIG])
        assertEquals("all", producerProperties[ProducerConfig.ACKS_CONFIG])
        assertEquals(true, producerProperties[ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG])
        assertEquals(StringSerializer::class.java, producerProperties[ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG])
        assertEquals(StringSerializer::class.java, producerProperties[ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG])
    }

    @Test
    fun `consumer defaults match the shared topic and bounded retry contract`() {
        val properties = KafkaConsumerProperties()

        assertEquals(false, properties.enabled)
        assertEquals("reactive-messages", properties.inputTopic)
        assertEquals("db.message", properties.persistedTopic)
        assertEquals("reactive-messages.DLT", properties.dltTopic)
        assertEquals("", properties.transactionalId)
        assertEquals(3, properties.retryMaxAttempts)
        assertEquals(Duration.ofMillis(100), properties.retryInitialBackoff)
        assertEquals(Duration.ofSeconds(2), properties.retryMaxBackoff)
        assertEquals(Duration.ofSeconds(35), properties.shutdownDrainTimeout)
        assertEquals(Duration.ofSeconds(5), properties.shutdownCleanupTimeout)
        assertEquals(Duration.ofSeconds(45), properties.shutdownPhaseTimeout)
    }

    @Test
    fun `enabled consumers without a per instance transactional ID fail fast instead of sharing a fallback`() {
        repeat(2) {
            val error = assertThrows(IllegalArgumentException::class.java) {
                KafkaConsumerProperties(enabled = true)
            }

            assertEquals("Enabled consumer transactional ID must not be blank", error.message)
        }
    }

    @Test
    fun `application yaml does not provide a shared transactional ID fallback`() {
        val yaml = ClassPathResource("application.yaml").inputStream.bufferedReader().use { it.readText() }

        assertTrue(yaml.contains("transactional-id: \${KAFKA_TRANSACTIONAL_ID:}"))
    }

    @ParameterizedTest
    @MethodSource("duplicateTopics")
    fun `input persisted and DLT topics must be mutually distinct`(
        inputTopic: String,
        persistedTopic: String,
        dltTopic: String,
    ) {
        val error = assertThrows(IllegalArgumentException::class.java) {
            KafkaConsumerProperties(
                inputTopic = inputTopic,
                persistedTopic = persistedTopic,
                dltTopic = dltTopic,
            )
        }

        assertEquals("Consumer input, persisted, and DLT topics must be distinct", error.message)
    }

    @Test
    fun `invalid retry range is rejected without exposing configuration values`() {
        val error = assertThrows(IllegalArgumentException::class.java) {
            KafkaConsumerProperties(
                retryMaxAttempts = 0,
                retryInitialBackoff = Duration.ofSeconds(3),
                retryMaxBackoff = Duration.ofSeconds(2),
            )
        }

        assertEquals("Consumer retry max attempts must be positive", error.message)
    }

    @ParameterizedTest
    @MethodSource("invalidShutdownBudgets")
    fun `shutdown budgets must be positive and fit inside the Spring lifecycle phase`(
        drainTimeout: Duration,
        cleanupTimeout: Duration,
        phaseTimeout: Duration,
        expectedMessage: String,
    ) {
        val error = assertThrows(IllegalArgumentException::class.java) {
            KafkaConsumerProperties(
                shutdownDrainTimeout = drainTimeout,
                shutdownCleanupTimeout = cleanupTimeout,
                shutdownPhaseTimeout = phaseTimeout,
            )
        }

        assertEquals(expectedMessage, error.message)
    }

    private companion object {
        @JvmStatic
        fun duplicateTopics(): Stream<Arguments> = Stream.of(
            Arguments.of("same", "same", "dlt"),
            Arguments.of("input", "same", "same"),
            Arguments.of("same", "persisted", "same"),
        )

        @JvmStatic
        fun invalidShutdownBudgets(): Stream<Arguments> = Stream.of(
            Arguments.of(
                Duration.ZERO,
                Duration.ofSeconds(5),
                Duration.ofSeconds(45),
                "Consumer shutdown drain timeout must be positive",
            ),
            Arguments.of(
                Duration.ofSeconds(35),
                Duration.ZERO,
                Duration.ofSeconds(45),
                "Consumer shutdown cleanup timeout must be positive",
            ),
            Arguments.of(
                Duration.ofSeconds(35),
                Duration.ofSeconds(5),
                Duration.ZERO,
                "Spring lifecycle phase timeout must be positive",
            ),
            Arguments.of(
                Duration.ofSeconds(40),
                Duration.ofSeconds(5),
                Duration.ofSeconds(45),
                "Consumer shutdown budgets must be less than Spring lifecycle phase timeout",
            ),
        )
    }
}
