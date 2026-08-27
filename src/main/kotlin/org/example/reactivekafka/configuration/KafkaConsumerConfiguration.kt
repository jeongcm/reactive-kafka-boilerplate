package org.example.reactivekafka.configuration

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.kafka.common.serialization.StringSerializer
import org.example.reactivekafka.adapter.input.kafka.ConsumedRecordHandler
import org.example.reactivekafka.adapter.input.kafka.ConsumerRetryPolicy
import org.example.reactivekafka.adapter.input.kafka.ConsumerTerminalFailureHandler
import org.example.reactivekafka.adapter.input.kafka.KafkaConsumedRecordProcessor
import org.example.reactivekafka.adapter.input.kafka.ReactiveMessageConsumer
import org.example.reactivekafka.adapter.input.kafka.SpringContextConsumerTerminalFailureHandler
import org.example.reactivekafka.adapter.output.kafka.ReactorKafkaConsumedEventPublisher
import org.example.reactivekafka.application.port.input.PersistConsumedMessageUseCase
import org.example.reactivekafka.application.port.output.ConsumedEventPublisher
import org.springframework.beans.factory.annotation.Qualifier
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.context.annotation.DependsOn
import org.springframework.context.ConfigurableApplicationContext
import reactor.kafka.receiver.KafkaReceiver
import reactor.kafka.receiver.ReceiverOptions
import reactor.kafka.sender.KafkaSender
import reactor.kafka.sender.SenderOptions

/**
 * 소비 기능이 켜졌을 때 read-committed Receiver와 transactional Sender 및 exactly-once 입력 어댑터를 조립한다.
 * HTTP Producer Sender와 별도 transactional ID를 사용해 생산 경계와 DB 소비 경계를 분리한다.
 */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(prefix = "app.consumer", name = ["enabled"], havingValue = "true")
@EnableConfigurationProperties(KafkaConsumerProperties::class)
class KafkaConsumerConfiguration {
    /** 자동 offset commit을 끄고 committed 입력만 구독하는 Receiver 설정을 만든다. */
    @Bean("consumerReceiverOptions")
    fun consumerReceiverOptions(properties: KafkaConsumerProperties): ReceiverOptions<String, String> =
        ReceiverOptions.create<String, String>(
            mapOf(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG to properties.bootstrapServers,
                ConsumerConfig.GROUP_ID_CONFIG to properties.groupId,
                ConsumerConfig.CLIENT_ID_CONFIG to properties.clientId,
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG to StringDeserializer::class.java,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG to StringDeserializer::class.java,
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG to false,
                ConsumerConfig.ISOLATION_LEVEL_CONFIG to "read_committed",
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG to "earliest",
            ),
        ).subscription(listOf(properties.inputTopic))

    /** 결과와 offset을 함께 commit할 멱등 transactional Sender 설정을 만든다. */
    @Bean("consumerSenderOptions")
    fun consumerSenderOptions(properties: KafkaConsumerProperties): SenderOptions<String, String> =
        SenderOptions.create(
            mapOf(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG to properties.bootstrapServers,
                ProducerConfig.CLIENT_ID_CONFIG to "${properties.clientId}-transactional",
                ProducerConfig.TRANSACTIONAL_ID_CONFIG to properties.transactionalId,
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG to StringSerializer::class.java,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG to StringSerializer::class.java,
                ProducerConfig.ACKS_CONFIG to "all",
                ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG to true,
            ),
        )

    /** 입력 Topic을 exactly-once 방식으로 받을 Reactor Kafka Receiver를 생성한다. */
    @Bean("consumerKafkaReceiver")
    fun consumerKafkaReceiver(
        @Qualifier("consumerReceiverOptions") options: ReceiverOptions<String, String>,
    ): KafkaReceiver<String, String> = KafkaReceiver.create(options)

    /** Kafka transaction manager를 제공하는 전용 Sender를 생성한다. */
    @Bean("consumerKafkaSender", destroyMethod = "close")
    fun consumerKafkaSender(
        @Qualifier("consumerSenderOptions") options: SenderOptions<String, String>,
    ): KafkaSender<String, String> = KafkaSender.create(options)

    /** 저장 결과와 안전한 DLT envelope를 같은 transactional Sender로 발행하는 포트를 등록한다. */
    @Bean
    fun consumedEventPublisher(
        @Qualifier("consumerKafkaSender") sender: KafkaSender<String, String>,
        objectMapper: ObjectMapper,
        properties: KafkaConsumerProperties,
    ): ConsumedEventPublisher = ReactorKafkaConsumedEventPublisher(
        sender,
        objectMapper,
        properties.persistedTopic,
        properties.dltTopic,
    )

    /** 소비 전달 전체에 적용할 bounded exponential backoff 정책을 등록한다. */
    @Bean
    fun consumerRetryPolicy(properties: KafkaConsumerProperties): ConsumerRetryPolicy =
        ConsumerRetryPolicy(
            properties.retryMaxAttempts,
            properties.retryInitialBackoff,
            properties.retryMaxBackoff,
        )

    /** 역직렬화·필수 값 검증·저장/DLT 분기를 담당하는 레코드 처리기를 등록한다. */
    @Bean
    fun consumedRecordHandler(
        useCase: PersistConsumedMessageUseCase,
        publisher: ConsumedEventPublisher,
        objectMapper: ObjectMapper,
    ): ConsumedRecordHandler = KafkaConsumedRecordProcessor(useCase, publisher, objectMapper)

    /** terminal 소비 오류가 발생하면 HTTP를 포함한 애플리케이션 컨텍스트 전체를 종료한다. */
    @Bean
    fun consumerTerminalFailureHandler(
        context: ConfigurableApplicationContext,
    ): ConsumerTerminalFailureHandler = SpringContextConsumerTerminalFailureHandler(context)

    /** SmartLifecycle이 새 수신 중단과 in-flight transaction 정리 후 Sender를 닫도록 등록한다. */
    @Bean(destroyMethod = "close")
    @DependsOn("consumerKafkaSender")
    fun reactiveMessageConsumer(
        @Qualifier("consumerKafkaReceiver") receiver: KafkaReceiver<String, String>,
        @Qualifier("consumerKafkaSender") sender: KafkaSender<String, String>,
        handler: ConsumedRecordHandler,
        retryPolicy: ConsumerRetryPolicy,
        terminalFailureHandler: ConsumerTerminalFailureHandler,
        properties: KafkaConsumerProperties,
    ): ReactiveMessageConsumer = ReactiveMessageConsumer(
        receiver = receiver,
        sender = sender,
        handler = handler,
        retryPolicy = retryPolicy,
        terminalFailureHandler = terminalFailureHandler,
        shutdownDrainTimeout = properties.shutdownDrainTimeout,
        shutdownCleanupTimeout = properties.shutdownCleanupTimeout,
    )
}
