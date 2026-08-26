package org.example.reactivekafka.adapter.input.web.route

import org.example.reactivekafka.adapter.input.web.handler.MessageHandler
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.http.MediaType
import org.springframework.web.reactive.function.server.RouterFunction
import org.springframework.web.reactive.function.server.ServerResponse
import org.springframework.web.reactive.function.server.router

/**
 * 메시지 API의 URI와 HTTP 조건을 핸들러에 연결하는 WebFlux 라우팅 구성이다.
 * 전송 계층 경계만 정의하며 발행 규칙은 핸들러와 유스케이스에 위임한다.
 */
@Configuration(proxyBeanMethods = false)
class MessageRoute(
    private val handler: MessageHandler,
) {
    /** JSON 요청만 메시지 발행 핸들러로 라우팅하는 RouterFunction을 등록한다. */
    @Bean
    fun routes(): RouterFunction<ServerResponse> = router {
        accept(MediaType.APPLICATION_JSON).nest {
            POST("/api/v1/messages", handler::publish)
        }
    }
}
