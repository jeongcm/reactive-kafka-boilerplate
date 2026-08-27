package org.example.reactivekafka.adapter.output.mysql

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.fasterxml.jackson.module.kotlin.readValue
import io.r2dbc.spi.ConnectionFactory
import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.admin.AdminClientConfig
import org.apache.kafka.clients.consumer.Consumer
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.errors.TimeoutException
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.kafka.common.serialization.StringSerializer
import org.example.reactivekafka.adapter.input.kafka.ConsumedRecordHandler
import org.example.reactivekafka.adapter.input.kafka.ConsumerRetryPolicy
import org.example.reactivekafka.adapter.input.kafka.KafkaConsumedRecordProcessor
import org.example.reactivekafka.adapter.input.kafka.ReactiveMessageConsumer
import org.example.reactivekafka.adapter.output.kafka.ReactorKafkaConsumedEventPublisher
import org.example.reactivekafka.application.port.input.PersistConsumedMessageUseCase
import org.example.reactivekafka.application.exception.IdempotencyConflictException
import org.example.reactivekafka.configuration.KafkaConsumerConfiguration
import org.example.reactivekafka.configuration.KafkaConsumerProperties
import org.example.reactivekafka.configuration.MysqlConfiguration
import org.example.reactivekafka.domain.message.MessageEvent
import org.example.reactivekafka.domain.message.MessagePersistedEvent
import org.example.reactivekafka.domain.message.PersistedMessage
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.opentest4j.TestAbortedException
import org.springframework.context.annotation.AnnotationConfigApplicationContext
import org.springframework.core.env.MapPropertySource
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker
import org.springframework.kafka.test.utils.KafkaTestUtils
import org.springframework.transaction.reactive.TransactionalOperator
import org.testcontainers.DockerClientFactory
import org.testcontainers.containers.MySQLContainer
import reactor.core.publisher.Mono
import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.sql.DriverManager
import java.time.Duration
import java.time.Instant
import java.util.UUID
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

class R2dbcConsumedMessageTransactionIntegrationTest {
    @BeforeEach
    fun clearTables() {
        jdbcConnection.createStatement().use { statement ->
            statement.executeUpdate("DELETE FROM outbox_events")
            statement.executeUpdate("DELETE FROM messages")
        }
    }

    @Test
    fun `enabled configuration creates R2DBC transaction beans for the manually applied schema`() {
        assertNotNull(context.getBean(ConnectionFactory::class.java))
        assertNotNull(context.getBean(TransactionalOperator::class.java))
        assertNotNull(context.getBean(R2dbcConsumedMessageTransaction::class.java))

        jdbcConnection.createStatement().use { statement ->
            statement.executeQuery("SHOW COLUMNS FROM outbox_events LIKE 'lease_until'").use { rows ->
                assertTrue(rows.next())
            }
            statement.executeQuery("SHOW COLUMNS FROM outbox_events LIKE 'claim_token'").use { rows ->
                assertTrue(rows.next())
            }
            statement.executeQuery("SHOW INDEX FROM outbox_events WHERE Key_name = 'idx_outbox_status_lease'").use { rows ->
                assertTrue(rows.next())
            }
        }
    }

    @Test
    fun `message and outbox are stored as one transaction`() {
        val event = testMessageEvent()

        val persisted = transaction.persist(event).block(Duration.ofSeconds(10))!!

        assertEquals(event.eventId, persisted.sourceEventId)
        assertEquals(event.key, persisted.key)
        assertEquals(event.payload, persisted.payload)
        assertEquals(event.occurredAt.truncatedTo(java.time.temporal.ChronoUnit.MICROS), persisted.occurredAt)
        assertEquals(1, rowCount("messages"))
        assertEquals(1, rowCount("outbox_events"))
        assertOutboxMatches(event, persisted)
    }

    @Test
    fun `outbox insert failure rolls back the message insert`() {
        jdbcConnection.createStatement().use { statement ->
            statement.execute(
                """CREATE TRIGGER fail_outbox BEFORE INSERT ON outbox_events
                    FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'forced outbox failure'""",
            )
        }
        try {
            val failure = runCatching {
                transaction.persist(testMessageEvent()).block(Duration.ofSeconds(10))
            }.exceptionOrNull()

            assertNotNull(failure)
            assertEquals(0, rowCount("messages"))
            assertEquals(0, rowCount("outbox_events"))
        } finally {
            jdbcConnection.createStatement().use { it.execute("DROP TRIGGER IF EXISTS fail_outbox") }
        }
    }

    @Test
    fun `identical source event is idempotent and returns the original message id`() {
        val event = testMessageEvent()
        val first = transaction.persist(event).block(Duration.ofSeconds(10))!!

        val replay = transaction.persist(
            event.copy(occurredAt = event.occurredAt.plusNanos(111)),
        ).block(Duration.ofSeconds(10))!!

        assertEquals(first.messageId, replay.messageId)
        assertEquals(1, rowCount("messages"))
        assertEquals(1, rowCount("outbox_events"))
        assertOutboxMatches(event, replay)
    }

    @Test
    fun `same source id with conflicting key payload or occurred at is rejected`() {
        val event = testMessageEvent()
        transaction.persist(event).block(Duration.ofSeconds(10))
        val conflicts = listOf(
            event.copy(key = "customer-2"),
            event.copy(payload = "different"),
            event.copy(occurredAt = event.occurredAt.plusNanos(1_000)),
        )

        conflicts.forEach { conflict ->
            val failure = runCatching {
                transaction.persist(conflict).block(Duration.ofSeconds(10))
            }.exceptionOrNull()

            assertTrue(failure is IdempotencyConflictException, "unexpected failure: $failure")
        }
        assertEquals(1, rowCount("messages"))
        assertEquals(1, rowCount("outbox_events"))
    }

    @Test
    fun `DB commit followed by Kafka abort replays to one stored message outbox and one committed output`() {
        val suffix = UUID.randomUUID().toString()
        val inputTopic = "db-kafka-input-$suffix"
        val persistedTopic = "db-kafka-persisted-$suffix"
        val dltTopic = "db-kafka-dlt-$suffix"
        val group = "db-kafka-group-$suffix"
        broker.addTopics(inputTopic, persistedTopic, dltTopic)
        val input = testMessageEvent()
        sendInput(inputTopic, objectMapper.writeValueAsString(input))
        val persistenceResults = mutableListOf<MessagePersistedEvent>()
        val handlerAttempts = AtomicInteger()
        val properties = KafkaConsumerProperties(
            enabled = true,
            bootstrapServers = broker.brokersAsString,
            inputTopic = inputTopic,
            persistedTopic = persistedTopic,
            dltTopic = dltTopic,
            groupId = group,
            clientId = "$group-client",
            transactionalId = "$group-transaction",
        )
        val kafkaConfiguration = KafkaConsumerConfiguration()
        val sender = kafkaConfiguration.consumerKafkaSender(kafkaConfiguration.consumerSenderOptions(properties))
        val receiver = kafkaConfiguration.consumerKafkaReceiver(kafkaConfiguration.consumerReceiverOptions(properties))
        val publisher = ReactorKafkaConsumedEventPublisher(sender, objectMapper, persistedTopic, dltTopic)
        val delegate = context.getBean(PersistConsumedMessageUseCase::class.java)
        val recordingUseCase = object : PersistConsumedMessageUseCase {
            override fun persist(event: MessageEvent): Mono<MessagePersistedEvent> = delegate.persist(event)
                .doOnNext { result -> persistenceResults += result }
        }
        val processor = KafkaConsumedRecordProcessor(recordingUseCase, publisher, objectMapper)
        val handler = ConsumedRecordHandler { record ->
            processor.handle(record).then(
                Mono.defer {
                    if (handlerAttempts.incrementAndGet() == 1) {
                        Mono.error(TimeoutException("force first Kafka transaction abort after DB commit"))
                    } else {
                        Mono.empty()
                    }
                },
            )
        }

        try {
            ReactiveMessageConsumer(
                receiver,
                sender,
                handler,
                ConsumerRetryPolicy(3, Duration.ofMillis(100), Duration.ofMillis(200)),
            ).receive().next().block(Duration.ofSeconds(30))
        } finally {
            sender.close()
        }

        assertEquals(2, handlerAttempts.get())
        assertEquals(2, persistenceResults.size)
        assertNotEquals(persistenceResults[0].eventId, persistenceResults[1].eventId)
        assertEquals(input.eventId, persistenceResults[0].sourceEventId)
        assertEquals(input.eventId, persistenceResults[1].sourceEventId)
        assertEquals(persistenceResults[0].messageId, persistenceResults[1].messageId)
        assertEquals(1, rowCount("messages"))
        assertEquals(1, rowCount("outbox_events"))
        assertOutboxEventIdIsSeparate(persistenceResults)

        readConsumer(persistedTopic, "read-committed-$suffix", "read_committed").use { consumer ->
            val committed = KafkaTestUtils.getSingleRecord(consumer, persistedTopic, Duration.ofSeconds(10))
            val committedEvent = objectMapper.readValue<MessagePersistedEvent>(committed.value())
            assertEquals(persistenceResults[1], committedEvent)
            assertTrue(consumer.poll(Duration.ofMillis(500)).isEmpty)
        }
        readConsumer(persistedTopic, "read-uncommitted-$suffix", "read_uncommitted").use { consumer ->
            assertEquals(2, pollAtLeast(consumer, 2).size)
        }
        assertEquals(1L, committedOffset(group, inputTopic))
    }

    private fun assertOutboxEventIdIsSeparate(directResults: List<MessagePersistedEvent>) {
        jdbcConnection.createStatement().use { statement ->
            statement.executeQuery("SELECT event_id FROM outbox_events").use { rows ->
                assertTrue(rows.next())
                val outboxEventId = UUID.fromString(rows.getString("event_id"))
                directResults.forEach { direct -> assertNotEquals(outboxEventId, direct.eventId) }
            }
        }
    }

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

    private fun pollAtLeast(consumer: Consumer<String, String>, expected: Int) = buildList {
        val deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos()
        while (size < expected && System.nanoTime() < deadline) {
            addAll(consumer.poll(Duration.ofMillis(200)))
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

    private fun assertOutboxMatches(event: MessageEvent, persisted: PersistedMessage) {
        jdbcConnection.createStatement().use { statement ->
            statement.executeQuery(
                """SELECT id, event_id, source_event_id, event_type, aggregate_type, aggregate_id,
                    payload, status, retry_count, occurred_at, lease_until, claim_token
                    FROM outbox_events""",
            ).use { rows ->
                assertTrue(rows.next())
                val rowId = UUID.fromString(rows.getString("id"))
                val outboxEventId = UUID.fromString(rows.getString("event_id"))
                assertNotEquals(rowId, outboxEventId)
                assertNotEquals(event.eventId, outboxEventId)
                assertNotEquals(persisted.messageId, outboxEventId)
                assertEquals(event.eventId, UUID.fromString(rows.getString("source_event_id")))
                assertEquals("MESSAGE_SAVED", rows.getString("event_type"))
                assertEquals("MESSAGE", rows.getString("aggregate_type"))
                assertEquals(persisted.messageId, UUID.fromString(rows.getString("aggregate_id")))
                assertEquals("PENDING", rows.getString("status"))
                assertEquals(0, rows.getInt("retry_count"))
                assertEquals(persisted.savedAt, rows.getTimestamp("occurred_at").toInstant())
                assertEquals(null, rows.getTimestamp("lease_until"))
                assertEquals(null, rows.getString("claim_token"))

                val payload = objectMapper.readValue<MessagePersistedEvent>(rows.getString("payload"))
                assertEquals(outboxEventId, payload.eventId)
                assertEquals(event.eventId, payload.sourceEventId)
                assertEquals(persisted.messageId, payload.messageId)
                assertEquals(event.key, payload.key)
                assertEquals(event.payload, payload.payload)
                assertEquals(persisted.savedAt, payload.savedAt)
            }
        }
    }

    private fun rowCount(table: String): Int = jdbcConnection.createStatement().use { statement ->
        statement.executeQuery("SELECT COUNT(*) FROM $table").use { rows ->
            rows.next()
            rows.getInt(1)
        }
    }

    private fun testMessageEvent() = MessageEvent(
        eventId = UUID.randomUUID(),
        key = "customer-1",
        payload = """{"message":"hello mysql"}""",
        occurredAt = Instant.parse("2026-08-25T01:01:59.123456789Z"),
    )

    companion object {
        private val objectMapper: ObjectMapper = jacksonObjectMapper().findAndRegisterModules()
        private val mysql = TestMySQLContainer("mysql:8.4")
            .withDatabaseName("messages")
            .withUsername("test")
            .withPassword("test")
            .withCommand("--default-time-zone=+09:00")
        private lateinit var context: AnnotationConfigApplicationContext
        private lateinit var jdbcConnection: Connection
        private lateinit var transaction: R2dbcConsumedMessageTransaction
        private lateinit var broker: EmbeddedKafkaKraftBroker

        @JvmStatic
        @BeforeAll
        fun startMysqlAndContext() {
            if (!DockerClientFactory.instance().isDockerAvailable) {
                throw TestAbortedException("Docker provider unavailable; MySQL integration gate skipped")
            }
            mysql.start()
            broker = EmbeddedKafkaKraftBroker(1, 1).apply {
                brokerProperties(
                    mapOf(
                        "transaction.state.log.replication.factor" to "1",
                        "transaction.state.log.min.isr" to "1",
                        "offsets.topic.replication.factor" to "1",
                    ),
                )
                afterPropertiesSet()
            }
            jdbcConnection = DriverManager.getConnection(mysql.jdbcUrl, mysql.username, mysql.password)
            applyManualSchema()
            context = AnnotationConfigApplicationContext().apply {
                environment.propertySources.addFirst(
                    MapPropertySource(
                        "test-mysql",
                        mapOf(
                            "app.consumer.enabled" to "true",
                            "app.mysql.url" to "r2dbc:mysql://${mysql.host}:${mysql.getMappedPort(3306)}/${mysql.databaseName}",
                            "app.mysql.username" to mysql.username,
                            "app.mysql.password" to mysql.password,
                        ),
                    ),
                )
                registerBean("objectMapper", ObjectMapper::class.java, { objectMapper })
                register(MysqlConfiguration::class.java)
                refresh()
            }
            transaction = context.getBean(R2dbcConsumedMessageTransaction::class.java)
        }

        @JvmStatic
        @AfterAll
        fun stopMysqlAndContext() {
            if (::context.isInitialized) context.close()
            if (::jdbcConnection.isInitialized) jdbcConnection.close()
            if (::broker.isInitialized) broker.destroy()
            if (mysql.isRunning) mysql.stop()
        }

        private fun applyManualSchema() {
            val schema = Files.readString(Path.of("docs/sql/mysql-schema.sql"))
            jdbcConnection.createStatement().use { statement ->
                schema.split(";\n\n")
                    .map(String::trim)
                    .filter(String::isNotEmpty)
                    .forEach { statement.execute(it) }
            }
        }
    }

    private class TestMySQLContainer(image: String) : MySQLContainer<TestMySQLContainer>(image)
}
