package org.example.reactivekafka.configuration

import com.fasterxml.jackson.databind.ObjectMapper
import org.example.reactivekafka.adapter.output.kafka.ReactorKafkaMessagePublisher
import org.example.reactivekafka.adapter.input.web.handler.MessageHandler
import org.example.reactivekafka.application.port.input.PublishMessageUseCase
import org.example.reactivekafka.application.port.output.MessagePublisher
import org.example.reactivekafka.application.service.PublishMessageService
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import reactor.kafka.sender.KafkaSender

@Configuration(proxyBeanMethods = false)
class ApplicationConfiguration {
    @Bean
    fun messageHandler(useCase: PublishMessageUseCase): MessageHandler = MessageHandler(useCase)

    @Bean
    fun messagePublisher(
        sender: KafkaSender<String, String>,
        objectMapper: ObjectMapper,
        properties: KafkaProducerProperties,
    ): MessagePublisher = ReactorKafkaMessagePublisher(sender, objectMapper, properties.topic)

    @Bean
    fun publishMessageUseCase(publisher: MessagePublisher): PublishMessageUseCase =
        PublishMessageService(publisher)
}
