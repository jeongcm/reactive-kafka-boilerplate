package org.example.reactivekafka.adapter.output.kafka

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.kafka.clients.producer.ProducerRecord
import org.example.reactivekafka.application.exception.MessagePublicationException
import org.example.reactivekafka.application.port.output.MessagePublisher
import org.example.reactivekafka.domain.message.Message
import org.example.reactivekafka.domain.message.MessageEvent
import org.example.reactivekafka.domain.message.PublishResult
import org.slf4j.LoggerFactory
import reactor.core.publisher.Mono
import reactor.kafka.sender.KafkaSender
import reactor.kafka.sender.SenderRecord

/**
 * 발행 출력 포트를 Reactor Kafka로 구현하는 출력 어댑터다.
 *
 * 도메인 메시지를 Kafka 레코드로 직렬화하고 브로커 확인 메타데이터를 반환하며, 전송·직렬화 실패는
 * 애플리케이션이 처리할 수 있는 [MessagePublicationException]으로 경계를 변환한다.
 */
class ReactorKafkaMessagePublisher(
    private val sender: KafkaSender<String, String>,
    private val objectMapper: ObjectMapper,
    private val topic: String,
) : MessagePublisher {
    private val logger = LoggerFactory.getLogger(javaClass)

    /** Kafka 비동기 전송을 수행하고 브로커가 확정한 토픽·파티션·오프셋을 반환한다. */
    override fun publish(message: Message): Mono<PublishResult> =
        Mono.defer {
            val record = SenderRecord.create(
                ProducerRecord(topic, message.key, objectMapper.writeValueAsString(MessageEvent.from(message))),
                message.eventId,
            )

            sender.send(Mono.just(record))
                .single()
                .flatMap { result ->
                    result.exception()?.let { cause ->
                        logger.error("Message publication failed: eventId={}", message.eventId, cause)
                        Mono.error(MessagePublicationException(message.eventId, cause))
                    }
                        ?: Mono.just(
                            PublishResult(
                                eventId = result.correlationMetadata(),
                                topic = result.recordMetadata().topic(),
                                partition = result.recordMetadata().partition(),
                                offset = result.recordMetadata().offset(),
                            ),
                        )
                }
        }
            .onErrorMap({ it !is MessagePublicationException }) { cause ->
                logger.error("Message publication failed: eventId={}", message.eventId, cause)
                MessagePublicationException(message.eventId, cause)
            }
}
