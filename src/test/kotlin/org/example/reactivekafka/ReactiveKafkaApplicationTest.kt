package org.example.reactivekafka

import io.r2dbc.spi.ConnectionFactory
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Assertions.assertTrue
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.ApplicationContext
import org.springframework.transaction.reactive.TransactionalOperator

@SpringBootTest(properties = [
    "app.kafka.producer.bootstrap-servers=localhost:9092"
])
class ReactiveKafkaApplicationTest {
    @Autowired
    private lateinit var applicationContext: ApplicationContext

    @Test
    fun `producer only context starts without a database connection factory`() {
        assertTrue(applicationContext.getBeansOfType(ConnectionFactory::class.java).isEmpty())
        assertTrue(applicationContext.getBeansOfType(TransactionalOperator::class.java).isEmpty())
    }
}
