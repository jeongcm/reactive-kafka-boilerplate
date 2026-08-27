package org.example.reactivekafka.configuration

import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.common.serialization.StringSerializer
import org.springframework.beans.factory.annotation.Qualifier
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import reactor.kafka.sender.KafkaSender
import reactor.kafka.sender.SenderOptions

/**
 * Kafka 생산자 연결과 직렬화 옵션을 구성하는 인프라 설정이다.
 * 모든 확인 응답과 Kafka 멱등 생산자 옵션을 사용해 출력 어댑터가 신뢰할 수 있는 전송 결과를 받게 한다.
 */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(KafkaProducerProperties::class)
class KafkaProducerConfiguration {
    /** 애플리케이션 설정을 Reactor Kafka 생산자 옵션으로 변환한다. */
    @Bean
    fun senderOptions(properties: KafkaProducerProperties): SenderOptions<String, String> =
        SenderOptions.create(
            mapOf(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG to properties.bootstrapServers,
                ProducerConfig.CLIENT_ID_CONFIG to properties.clientId,
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG to StringSerializer::class.java,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG to StringSerializer::class.java,
                ProducerConfig.ACKS_CONFIG to "all",
                ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG to true,
            ),
        )

    /** 애플리케이션 종료 시 닫히는 Reactor Kafka Sender를 생성한다. */
    @Bean(destroyMethod = "close")
    fun kafkaSender(
        @Qualifier("senderOptions") options: SenderOptions<String, String>,
    ): KafkaSender<String, String> =
        KafkaSender.create(options)
}
