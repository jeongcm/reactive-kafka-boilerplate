package org.example.reactivekafka.adapter.output.kafka

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import org.apache.kafka.clients.consumer.Consumer
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.serialization.StringDeserializer
import org.example.reactivekafka.configuration.KafkaProducerConfiguration
import org.example.reactivekafka.configuration.KafkaProducerProperties
import org.example.reactivekafka.domain.message.Message
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration
import org.springframework.context.annotation.AnnotationConfigApplicationContext
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker
import org.springframework.kafka.test.utils.KafkaTestUtils
import reactor.kafka.sender.KafkaSender
import reactor.test.StepVerifier
import java.time.Duration
import java.time.Instant
import java.util.UUID

class ReactorKafkaRuntimeCompatibilityTest {
    private lateinit var broker: EmbeddedKafkaKraftBroker
    private lateinit var sender: KafkaSender<String, String>
    private lateinit var consumer: Consumer<String, String>
    private lateinit var publisher: ReactorKafkaMessagePublisher
    private lateinit var jacksonContext: AnnotationConfigApplicationContext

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
        consumer = KafkaConsumer(
            KafkaTestUtils.consumerProps("reactor-kafka-runtime-compatibility-test", "true", broker),
            StringDeserializer(),
            StringDeserializer(),
        )
        broker.consumeFromAnEmbeddedTopic(consumer, TOPIC)

        jacksonContext = AnnotationConfigApplicationContext(JacksonAutoConfiguration::class.java)
        val objectMapper = jacksonContext.getBean(ObjectMapper::class.java)
        publisher = ReactorKafkaMessagePublisher(sender, objectMapper, TOPIC)
    }

    @AfterEach
    fun tearDown() {
        if (::jacksonContext.isInitialized) {
            jacksonContext.close()
        }
        if (::consumer.isInitialized) {
            consumer.close()
        }
        if (::sender.isInitialized) {
            sender.close()
        }
        if (::broker.isInitialized) {
            broker.destroy()
        }
    }

    @Test
    fun `real publisher sends the common event JSON and message key through an embedded Kafka broker`() {
        val eventId = UUID.fromString("88a977ed-94ac-42bc-9193-094f1d72099b")
        val occurredAt = Instant.parse("2026-08-25T01:02:03.456Z")

        StepVerifier.create(
            publisher.publish(Message(eventId, "customer-1", "hello", occurredAt)),
        )
            .assertNext { result ->
                assertEquals(eventId, result.eventId)
                assertEquals(TOPIC, result.topic)
                assertEquals(0, result.partition)
                assertTrue(result.offset >= 0)
            }
            .verifyComplete()

        val consumed = KafkaTestUtils.getSingleRecord(consumer, TOPIC, Duration.ofSeconds(10))
        assertEquals("customer-1", consumed.key())
        assertEquals(
            jacksonObjectMapper().readTree(
                """{"eventId":"88a977ed-94ac-42bc-9193-094f1d72099b","key":"customer-1","payload":"hello","occurredAt":"2026-08-25T01:02:03.456Z"}""",
            ),
            jacksonObjectMapper().readTree(consumed.value()),
        )
    }

    private companion object {
        const val TOPIC = "reactor-kafka-runtime-compatibility"
    }
}
