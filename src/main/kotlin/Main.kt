package org.example.reactivekafka

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.autoconfigure.r2dbc.R2dbcAutoConfiguration
import org.springframework.boot.runApplication

/**
 * HTTP API와 Kafka 생산자 구성을 시작하는 Spring Boot 애플리케이션 진입 설정이다.
 *
 * 소비자용 R2DBC 구성은 기능 플래그가 켜질 때 별도 구성에서 만들므로, 기본 자동 구성은 제외한다.
 */
@SpringBootApplication(exclude = [R2dbcAutoConfiguration::class])
class ReactiveKafkaApplication

/** 애플리케이션 컨텍스트를 부트스트랩하는 JVM 진입점이다. */
fun main(args: Array<String>) {
    runApplication<ReactiveKafkaApplication>(*args)
}
