package org.example.reactivekafka.adapter.output.kafka

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.kafka.clients.producer.ProducerRecord
import org.example.reactivekafka.application.port.output.ConsumedEventPublisher
import org.example.reactivekafka.domain.message.DeadLetterEvent
import org.example.reactivekafka.domain.message.MessagePersistedEvent
import reactor.core.publisher.Mono
import reactor.kafka.sender.KafkaSender
import reactor.kafka.sender.SenderRecord

/**
 * 소비자가 연 Kafka 트랜잭션의 Sender로 저장 결과와 DLT 이벤트를 발행하는 출력 어댑터다.
 * 반환 Mono는 delivery report까지 확인하므로 상위 batch가 성공해야만 offset과 함께 commit할 수 있다.
 */
class ReactorKafkaConsumedEventPublisher(
    private val sender: KafkaSender<String, String>,
    private val objectMapper: ObjectMapper,
    private val persistedTopic: String,
    private val dltTopic: String,
) : ConsumedEventPublisher {
    /** 저장 결과 JSON을 결과 Topic에 원본 업무 키로 발행한다. */
    override fun publishPersisted(event: MessagePersistedEvent): Mono<Void> = Mono.defer {
        send(
            ProducerRecord(
                persistedTopic,
                event.key,
                objectMapper.writeValueAsString(event),
            ),
        )
    }

    /** 원본 Value와 Key가 없는 안전한 DLT JSON을 별도 Topic에 발행한다. */
    override fun publishDeadLetter(event: DeadLetterEvent): Mono<Void> = Mono.defer {
        send(
            ProducerRecord<String, String>(
                dltTopic,
                null,
                objectMapper.writeValueAsString(event),
            ),
        )
    }

    private fun send(record: ProducerRecord<String, String>): Mono<Void> =
        sender.send(Mono.just(SenderRecord.create(record, Unit)))
            .single()
            .flatMap { result ->
                result.exception()?.let { Mono.error(it) } ?: Mono.empty()
            }
}
