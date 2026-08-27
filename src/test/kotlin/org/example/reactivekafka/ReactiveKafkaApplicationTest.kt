package org.example.reactivekafka

import io.r2dbc.spi.ConnectionFactory
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Assertions.assertEquals
import org.example.reactivekafka.adapter.input.kafka.ReactiveMessageConsumer
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.ApplicationContext
import org.springframework.boot.autoconfigure.context.LifecycleProperties
import org.springframework.boot.autoconfigure.web.ServerProperties
import org.springframework.boot.web.server.Shutdown
import org.springframework.transaction.reactive.TransactionalOperator
import java.time.Duration

@SpringBootTest(properties = [
    "app.kafka.producer.bootstrap-servers=localhost:9092"
])
class ReactiveKafkaApplicationTest {
    @Autowired
    private lateinit var applicationContext: ApplicationContext

    @Autowired
    private lateinit var serverProperties: ServerProperties

    @Autowired
    private lateinit var lifecycleProperties: LifecycleProperties

    @Test
    fun `producer only context starts without a database connection factory`() {
        assertTrue(applicationContext.getBeansOfType(ConnectionFactory::class.java).isEmpty())
        assertTrue(applicationContext.getBeansOfType(TransactionalOperator::class.java).isEmpty())
        assertTrue(applicationContext.getBeansOfType(ReactiveMessageConsumer::class.java).isEmpty())
    }

    @Test
    fun `application enables graceful server shutdown with a bounded lifecycle phase timeout`() {
        assertEquals(Shutdown.GRACEFUL, serverProperties.shutdown)
        assertEquals(Duration.ofSeconds(45), lifecycleProperties.timeoutPerShutdownPhase)
    }
}
