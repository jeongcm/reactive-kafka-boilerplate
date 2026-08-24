package org.example.reactivekafka

import org.junit.jupiter.api.Test
import org.springframework.boot.test.context.SpringBootTest

@SpringBootTest(properties = [
    "spring.r2dbc.url=r2dbc:mysql://localhost:3306/reactive_kafka",
    "app.kafka.producer.bootstrap-servers=localhost:9092"
])
class ReactiveKafkaApplicationTest {
    @Test
    fun contextLoads() = Unit
}
