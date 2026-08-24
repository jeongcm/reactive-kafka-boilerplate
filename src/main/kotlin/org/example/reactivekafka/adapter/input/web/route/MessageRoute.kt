package org.example.reactivekafka.adapter.input.web.route

import org.example.reactivekafka.adapter.input.web.handler.MessageHandler
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.http.MediaType
import org.springframework.web.reactive.function.server.RouterFunction
import org.springframework.web.reactive.function.server.ServerResponse
import org.springframework.web.reactive.function.server.router

@Configuration(proxyBeanMethods = false)
class MessageRoute(
    private val handler: MessageHandler,
) {
    @Bean
    fun routes(): RouterFunction<ServerResponse> = router {
        accept(MediaType.APPLICATION_JSON).nest {
            POST("/api/v1/messages", handler::publish)
        }
    }
}
