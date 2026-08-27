package org.example.reactivekafka.adapter.input.kafka

import org.apache.kafka.clients.consumer.ConsumerRecord
import reactor.core.publisher.Mono

/** exactly-once batch 안의 Kafka 레코드 하나를 저장 또는 DLT 발행으로 완료하는 입력 경계다. */
fun interface ConsumedRecordHandler {
    /** 레코드 처리가 broker 확인까지 끝났을 때 완료되고, 실패하면 Kafka transaction abort를 위해 오류를 전달한다. */
    fun handle(record: ConsumerRecord<String, String>): Mono<Void>
}
