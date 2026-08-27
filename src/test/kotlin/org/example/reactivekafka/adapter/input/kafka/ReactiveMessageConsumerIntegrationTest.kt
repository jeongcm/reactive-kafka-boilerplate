package org.example.reactivekafka.adapter.input.kafka

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.SerializationFeature
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.admin.AdminClientConfig
import org.apache.kafka.clients.consumer.Consumer
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.Producer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.KafkaException
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.errors.ProducerFencedException
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.kafka.common.serialization.StringSerializer
import org.example.reactivekafka.adapter.output.kafka.ReactorKafkaConsumedEventPublisher
import org.example.reactivekafka.application.port.input.PersistConsumedMessageUseCase
import org.example.reactivekafka.configuration.KafkaConsumerConfiguration
import org.example.reactivekafka.configuration.KafkaConsumerProperties
import org.example.reactivekafka.domain.message.MessageEvent
import org.example.reactivekafka.domain.message.MessagePersistedEvent
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker
import org.springframework.kafka.test.utils.KafkaTestUtils
import reactor.core.publisher.Mono
import reactor.kafka.receiver.KafkaReceiver
import reactor.kafka.sender.KafkaSender
import reactor.kafka.sender.SenderOptions
import java.time.Duration
import java.time.Instant
import java.util.UUID
import java.util.concurrent.TimeUnit
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference

class ReactiveMessageConsumerIntegrationTest {
    @Test
    fun `committed result visibility and input offset advance happen in one Kafka transaction`() {
        val topics = topics("commit")
        val group = "eos-commit-${UUID.randomUUID()}"
        addTopics(topics)
        sendInput(topics.input, objectMapper.writeValueAsString(MESSAGE_EVENT))
        val persistenceCalls = AtomicInteger()

        withRuntime(topics, group) { sender, receiver, publisher ->
            val processor = KafkaConsumedRecordProcessor(
                persistUseCase {
                    persistenceCalls.incrementAndGet()
                    Mono.just(PERSISTED_EVENT)
                },
                publisher,
                objectMapper,
            )

            ReactiveMessageConsumer(receiver, sender, processor, retryPolicy()).receive()
                .next()
                .block(Duration.ofSeconds(20))
        }

        readConsumer(topics.persisted, "verify-commit", "read_committed").use { consumer ->
            val output = KafkaTestUtils.getSingleRecord(consumer, topics.persisted, Duration.ofSeconds(10))
            assertEquals("customer-1", output.key())
            assertEquals(objectMapper.valueToTree(PERSISTED_EVENT), objectMapper.readTree(output.value()))
        }
        assertEquals(1L, committedOffset(group, topics.input))
        assertEquals(1, persistenceCalls.get())
    }

    @Test
    fun `aborted output is hidden from read committed consumers and input offset is not committed`() {
        val topics = topics("abort")
        val group = "eos-abort-${UUID.randomUUID()}"
        addTopics(topics)
        sendInput(topics.input, objectMapper.writeValueAsString(MESSAGE_EVENT))

        val failure = withRuntime(topics, group) { sender, receiver, publisher ->
            val handler = ConsumedRecordHandler {
                publisher.publishPersisted(PERSISTED_EVENT)
                    .then(Mono.error(KafkaException("forced failure after output delivery")))
            }
            runCatching {
                ReactiveMessageConsumer(receiver, sender, handler, retryPolicy()).receive()
                    .next()
                    .block(Duration.ofSeconds(20))
            }.exceptionOrNull()
        }

        assertNotNull(failure)
        readConsumer(topics.persisted, "verify-abort-committed", "read_committed").use { consumer ->
            assertTrue(consumer.poll(Duration.ofSeconds(2)).isEmpty)
        }
        readConsumer(topics.persisted, "verify-abort-uncommitted", "read_uncommitted").use { consumer ->
            assertEquals(
                PERSISTED_EVENT.eventId.toString(),
                objectMapper.readTree(
                    KafkaTestUtils.getSingleRecord(consumer, topics.persisted, Duration.ofSeconds(10)).value(),
                ).get("eventId").asText(),
            )
        }
        assertFalse(committedOffset(group, topics.input) == 1L)
    }

    @Test
    fun `malformed input publishes a safe committed DLT envelope and commits its offset`() {
        val topics = topics("dlt")
        val group = "eos-dlt-${UUID.randomUUID()}"
        addTopics(topics)
        val secretInput = "{\"password\":\"do-not-copy\""
        sendInput(topics.input, secretInput)
        val persistenceCalls = AtomicInteger()

        withRuntime(topics, group) { sender, receiver, publisher ->
            val processor = KafkaConsumedRecordProcessor(
                persistUseCase {
                    persistenceCalls.incrementAndGet()
                    Mono.error(AssertionError("malformed input must not reach persistence"))
                },
                publisher,
                objectMapper,
            )

            ReactiveMessageConsumer(receiver, sender, processor, retryPolicy()).receive()
                .next()
                .block(Duration.ofSeconds(20))
        }

        readConsumer(topics.dlt, "verify-dlt", "read_committed").use { consumer ->
            val dlt = KafkaTestUtils.getSingleRecord(consumer, topics.dlt, Duration.ofSeconds(10))
            assertEquals(
                objectMapper.readTree(
                    """{"reason":"INVALID_JSON","sourceTopic":"${topics.input}","sourcePartition":0,"sourceOffset":0}""",
                ),
                objectMapper.readTree(dlt.value()),
            )
            assertFalse(dlt.value().contains(secretInput))
        }
        assertEquals(1L, committedOffset(group, topics.input))
        assertEquals(0, persistenceCalls.get())
    }

    @Test
    fun `terminal failure closes the real transactional sender off its scheduler before invoking failure boundary`() {
        val topics = topics("terminal-close")
        val group = "eos-terminal-close-${UUID.randomUUID()}"
        addTopics(topics)
        sendInput(topics.input, objectMapper.writeValueAsString(MESSAGE_EVENT))
        val properties = KafkaConsumerProperties(
            enabled = true,
            bootstrapServers = broker.brokersAsString,
            inputTopic = topics.input,
            persistedTopic = topics.persisted,
            dltTopic = topics.dlt,
            groupId = group,
            clientId = "$group-client",
            transactionalId = "$group-transaction",
        )
        val terminalSignalThread = AtomicReference<String>()
        val senderCloseInvocationThread = AtomicReference<String>()
        val producerCloseThread = AtomicReference<String>()
        val producerRemoved = CountDownLatch(1)
        val failureBoundaryReached = CountDownLatch(1)
        val receivedFailure = AtomicReference<Throwable>()
        val options = configuration.consumerSenderOptions(properties).producerListener(
            object : SenderOptions.ProducerListener {
                override fun producerRemoved(id: String, producer: Producer<*, *>) {
                    producerCloseThread.set(Thread.currentThread().name)
                    producerRemoved.countDown()
                }
            },
        )
        val actualSender = configuration.consumerKafkaSender(options)
        val sender = object : KafkaSender<String, String> by actualSender {
            override fun close() {
                senderCloseInvocationThread.set(Thread.currentThread().name)
                actualSender.close()
            }
        }
        val receiver = configuration.consumerKafkaReceiver(configuration.consumerReceiverOptions(properties))
        val publisher = ReactorKafkaConsumedEventPublisher(sender, objectMapper, topics.persisted, topics.dlt)
        val terminal = ProducerFencedException("forced terminal failure after output delivery")
        val handler = ConsumedRecordHandler {
            publisher.publishPersisted(PERSISTED_EVENT)
                .then(Mono.defer {
                    terminalSignalThread.set(Thread.currentThread().name)
                    Mono.error(terminal)
                })
        }
        val consumer = ReactiveMessageConsumer(
            receiver,
            sender,
            handler,
            retryPolicy(),
            ConsumerTerminalFailureHandler { failure ->
                receivedFailure.set(failure)
                failureBoundaryReached.countDown()
            },
        )

        try {
            consumer.start()

            assertTrue(failureBoundaryReached.await(20, TimeUnit.SECONDS), "terminal failure boundary was not reached")
            assertTrue(producerRemoved.await(1, TimeUnit.SECONDS), "transactional producer was not closed")
            assertSame(terminal, receivedFailure.get())
            assertTrue(senderCloseInvocationThread.get().contains("boundedElastic"), senderCloseInvocationThread.get())
            assertFalse(terminalSignalThread.get() == senderCloseInvocationThread.get())
            assertTrue(producerCloseThread.get().isNotBlank())
        } finally {
            consumer.close()
        }
    }

    private fun <T> withRuntime(
        topics: Topics,
        group: String,
        block: (KafkaSender<String, String>, KafkaReceiver<String, String>, ReactorKafkaConsumedEventPublisher) -> T,
    ): T {
        val properties = KafkaConsumerProperties(
            enabled = true,
            bootstrapServers = broker.brokersAsString,
            inputTopic = topics.input,
            persistedTopic = topics.persisted,
            dltTopic = topics.dlt,
            groupId = group,
            clientId = "$group-client",
            transactionalId = "$group-transaction",
        )
        val sender = configuration.consumerKafkaSender(configuration.consumerSenderOptions(properties))
        val receiver = configuration.consumerKafkaReceiver(configuration.consumerReceiverOptions(properties))
        val publisher = ReactorKafkaConsumedEventPublisher(
            sender,
            objectMapper,
            topics.persisted,
            topics.dlt,
        )
        return try {
            block(sender, receiver, publisher)
        } finally {
            sender.close()
        }
    }

    private fun persistUseCase(
        action: (MessageEvent) -> Mono<MessagePersistedEvent>,
    ): PersistConsumedMessageUseCase = object : PersistConsumedMessageUseCase {
        override fun persist(event: MessageEvent): Mono<MessagePersistedEvent> = action(event)
    }

    private fun retryPolicy() = ConsumerRetryPolicy(3, Duration.ofMillis(100), Duration.ofSeconds(2))

    private fun sendInput(topic: String, value: String) {
        val properties = KafkaTestUtils.producerProps(broker).toMutableMap().apply {
            put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java)
            put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java)
        }
        KafkaProducer<String, String>(properties, StringSerializer(), StringSerializer()).use { producer ->
            producer.send(ProducerRecord(topic, "customer-1", value)).get(10, TimeUnit.SECONDS)
        }
    }

    private fun readConsumer(topic: String, group: String, isolation: String): Consumer<String, String> {
        val properties = KafkaTestUtils.consumerProps(group, "false", broker).toMutableMap().apply {
            put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, isolation)
            put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
            put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false)
        }
        return KafkaConsumer(properties, StringDeserializer(), StringDeserializer()).also { consumer ->
            broker.consumeFromAnEmbeddedTopic(consumer, topic)
        }
    }

    private fun committedOffset(group: String, topic: String): Long? = Admin.create(
        mapOf(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG to broker.brokersAsString),
    ).use { admin ->
        admin.listConsumerGroupOffsets(group)
            .partitionsToOffsetAndMetadata()
            .get(10, TimeUnit.SECONDS)[TopicPartition(topic, 0)]
            ?.offset()
    }

    private fun addTopics(topics: Topics) {
        broker.addTopics(topics.input, topics.persisted, topics.dlt)
    }

    private fun topics(suffix: String) = Topics(
        input = "reactive-messages-$suffix-${UUID.randomUUID()}",
        persisted = "db-message-$suffix-${UUID.randomUUID()}",
        dlt = "reactive-messages-dlt-$suffix-${UUID.randomUUID()}",
    )

    private data class Topics(val input: String, val persisted: String, val dlt: String)

    companion object {
        private val objectMapper: ObjectMapper = jacksonObjectMapper()
            .findAndRegisterModules()
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
        private val configuration = KafkaConsumerConfiguration()
        private lateinit var broker: EmbeddedKafkaKraftBroker
        private val MESSAGE_EVENT = MessageEvent(
            eventId = UUID.fromString("5bb31b71-8f9d-43c5-9127-0855d8f37729"),
            key = "customer-1",
            payload = "hello",
            occurredAt = Instant.parse("2026-08-26T01:02:03Z"),
        )
        private val PERSISTED_EVENT = MessagePersistedEvent(
            eventId = UUID.fromString("454b9816-038a-4810-8860-b96c6f701623"),
            sourceEventId = MESSAGE_EVENT.eventId,
            messageId = UUID.fromString("1264d704-a7b8-478d-85ef-876544b5ff64"),
            key = MESSAGE_EVENT.key,
            payload = MESSAGE_EVENT.payload,
            savedAt = Instant.parse("2026-08-26T01:02:04Z"),
        )

        @JvmStatic
        @BeforeAll
        fun startBroker() {
            broker = EmbeddedKafkaKraftBroker(1, 1)
            broker.brokerProperties(
                mapOf(
                    "transaction.state.log.replication.factor" to "1",
                    "transaction.state.log.min.isr" to "1",
                    "offsets.topic.replication.factor" to "1",
                ),
            )
            broker.afterPropertiesSet()
        }

        @JvmStatic
        @AfterAll
        fun stopBroker() {
            if (::broker.isInitialized) broker.destroy()
        }
    }
}
