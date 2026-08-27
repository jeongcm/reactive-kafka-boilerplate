package org.example.reactivekafka.configuration

import com.fasterxml.jackson.databind.ObjectMapper
import org.example.reactivekafka.adapter.output.kafka.ReactorKafkaMessagePublisher
import org.example.reactivekafka.adapter.input.web.handler.MessageHandler
import org.example.reactivekafka.application.port.input.PublishMessageUseCase
import org.example.reactivekafka.application.port.output.MessagePublisher
import org.example.reactivekafka.application.service.PublishMessageService
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.beans.factory.annotation.Qualifier
import reactor.kafka.sender.KafkaSender

/**
 * 입력 어댑터·발행 유스케이스·Kafka 출력 어댑터를 조립하는 애플리케이션 구성이다.
 * 각 Bean은 포트 타입으로 연결해 프레임워크 구성과 비즈니스 흐름의 의존 방향을 분리한다.
 */
@Configuration(proxyBeanMethods = false)
class ApplicationConfiguration {
    /** HTTP 핸들러에 발행 입력 포트 구현체를 주입한다. */
    @Bean
    fun messageHandler(useCase: PublishMessageUseCase): MessageHandler = MessageHandler(useCase)

    /** Reactor Kafka 구현체를 메시지 발행 출력 포트로 등록한다. */
    @Bean
    fun messagePublisher(
        @Qualifier("kafkaSender")
        sender: KafkaSender<String, String>,
        objectMapper: ObjectMapper,
        properties: KafkaProducerProperties,
    ): MessagePublisher = ReactorKafkaMessagePublisher(sender, objectMapper, properties.topic)

    /** 발행 유스케이스 구현체를 포트 타입으로 노출한다. */
    @Bean
    fun publishMessageUseCase(publisher: MessagePublisher): PublishMessageUseCase =
        PublishMessageService(publisher)
}
