package org.example.reactivekafka.adapter.input.kafka

import io.mockk.mockk
import io.mockk.verify
import org.junit.jupiter.api.Test
import org.springframework.context.ConfigurableApplicationContext
import reactor.core.scheduler.Schedulers

class SpringContextConsumerTerminalFailureHandlerTest {
    @Test
    fun `terminal consumer failure closes the application context`() {
        val context = mockk<ConfigurableApplicationContext>(relaxUnitFun = true)
        val handler = SpringContextConsumerTerminalFailureHandler(context, Schedulers.immediate())

        handler.handle(IllegalStateException("consumer terminated"))

        verify(exactly = 1) { context.close() }
    }
}
