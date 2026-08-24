package org.example.reactivekafka.adapter.output.kafka

import org.apache.kafka.clients.producer.ProducerRecord
import org.example.reactivekafka.configuration.KafkaProducerConfiguration
import org.example.reactivekafka.configuration.KafkaProducerProperties
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker
import reactor.core.publisher.Mono
import reactor.kafka.sender.KafkaSender
import reactor.kafka.sender.SenderRecord
import reactor.test.StepVerifier
import java.util.UUID

class ReactorKafkaRuntimeCompatibilityTest {
    private lateinit var broker: EmbeddedKafkaKraftBroker
    private lateinit var sender: KafkaSender<String, String>

    @BeforeEach
    fun setUp() {
        broker = EmbeddedKafkaKraftBroker(1, 1)
        broker.afterPropertiesSet()
        broker.addTopics(TOPIC)

        val configuration = KafkaProducerConfiguration()
        val properties = KafkaProducerProperties(
            bootstrapServers = broker.brokersAsString,
            topic = TOPIC,
            clientId = "reactor-kafka-runtime-compatibility-test",
        )
        sender = configuration.kafkaSender(configuration.senderOptions(properties))
    }

    @AfterEach
    fun tearDown() {
        if (::sender.isInitialized) {
            sender.close()
        }
        if (::broker.isInitialized) {
            broker.destroy()
        }
    }

    @Test
    fun `real configured sender publishes to an embedded Kafka broker with acknowledgement metadata`() {
        val eventId = UUID.fromString("88a977ed-94ac-42bc-9193-094f1d72099b")
        val record = SenderRecord.create(
            ProducerRecord(TOPIC, "customer-1", "hello"),
            eventId,
        )

        StepVerifier.create(sender.send(Mono.just(record)).single())
            .assertNext { result ->
                assertNull(result.exception())
                val metadata = result.recordMetadata()
                assertNotNull(metadata)
                assertEquals(TOPIC, metadata.topic())
                assertEquals(0, metadata.partition())
                assertTrue(metadata.offset() >= 0)
                assertEquals(eventId, result.correlationMetadata())
            }
            .verifyComplete()
    }

    private companion object {
        const val TOPIC = "reactor-kafka-runtime-compatibility"
    }
}
