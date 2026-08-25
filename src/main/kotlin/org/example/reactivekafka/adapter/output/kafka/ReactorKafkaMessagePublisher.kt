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

class ReactorKafkaMessagePublisher(
    private val sender: KafkaSender<String, String>,
    private val objectMapper: ObjectMapper,
    private val topic: String,
) : MessagePublisher {
    private val logger = LoggerFactory.getLogger(javaClass)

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
