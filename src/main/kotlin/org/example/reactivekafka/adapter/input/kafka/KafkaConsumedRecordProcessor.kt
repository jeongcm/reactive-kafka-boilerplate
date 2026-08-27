package org.example.reactivekafka.adapter.input.kafka

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.example.reactivekafka.application.port.input.PersistConsumedMessageUseCase
import org.example.reactivekafka.application.port.output.ConsumedEventPublisher
import org.example.reactivekafka.domain.message.DeadLetterEvent
import org.example.reactivekafka.domain.message.DeadLetterReason
import org.example.reactivekafka.domain.message.MessageEvent
import org.slf4j.LoggerFactory
import reactor.core.publisher.Mono
import java.time.Instant
import java.time.OffsetDateTime
import java.util.UUID

/**
 * Kafka 입력 JSON을 검증하고 정상 이벤트는 저장 유스케이스, 잘못된 이벤트는 안전한 DLT 발행으로 분기한다.
 * 오류 로그에는 원본 key/value나 역직렬화 예외 메시지를 남기지 않고 source 위치와 고정 reason만 사용한다.
 */
class KafkaConsumedRecordProcessor(
    private val useCase: PersistConsumedMessageUseCase,
    private val publisher: ConsumedEventPublisher,
    private val objectMapper: ObjectMapper,
) : ConsumedRecordHandler {
    private val logger = LoggerFactory.getLogger(javaClass)

    /** 입력 한 건을 검증한 뒤 현재 Kafka 트랜잭션 안에서 결과 또는 DLT delivery까지 완료한다. */
    override fun handle(record: ConsumerRecord<String, String>): Mono<Void> = Mono.defer {
        when (val decoded = decode(record.value())) {
            is Decoded.Valid -> {
                // R2DBC Mono는 messages+outbox DB commit 뒤 결과를 반환한다. 이후 Kafka가 abort되면 입력이
                // 재전달되며, source_event_id unique와 의미 비교가 같은 DB 효과를 다시 만들지 않게 한다.
                useCase.persist(decoded.event)
                    .flatMap(publisher::publishPersisted)
            }

            is Decoded.Invalid -> {
                logger.warn(
                    "Kafka input rejected: topic={}, partition={}, offset={}, reason={}",
                    record.topic(),
                    record.partition(),
                    record.offset(),
                    decoded.reason,
                )
                publisher.publishDeadLetter(
                    DeadLetterEvent(
                        reason = decoded.reason,
                        sourceTopic = record.topic(),
                        sourcePartition = record.partition(),
                        sourceOffset = record.offset(),
                    ),
                )
            }
        }
    }

    private fun decode(value: String?): Decoded {
        if (value == null) return Decoded.Invalid(DeadLetterReason.INVALID_JSON)
        val tree = try {
            objectMapper.readTree(value)
        } catch (_: Exception) {
            return Decoded.Invalid(DeadLetterReason.INVALID_JSON)
        }
        if (tree == null || !tree.isObject) return Decoded.Invalid(DeadLetterReason.VALIDATION_FAILED)

        val event = try {
            objectMapper.treeToValue(tree, MessageEvent::class.java)
        } catch (_: Exception) {
            return Decoded.Invalid(DeadLetterReason.VALIDATION_FAILED)
        }
        return if (hasValidRequiredValues(event, tree)) {
            Decoded.Valid(event)
        } else {
            Decoded.Invalid(DeadLetterReason.VALIDATION_FAILED)
        }
    }

    private fun hasValidRequiredValues(event: MessageEvent, tree: JsonNode): Boolean {
        if (
            event.eventId == ZERO_UUID ||
            event.key.isBlank() ||
            event.payload.isBlank() ||
            event.occurredAt == ZERO_TIME
        ) return false
        val occurredAtText = tree.get("occurredAt")?.takeIf(JsonNode::isTextual)?.asText() ?: return false
        return runCatching { OffsetDateTime.parse(occurredAtText).offset.totalSeconds == 0 }
            .getOrDefault(false)
    }

    /** 역직렬화 성공 여부를 오류 상세 없이 처리 흐름으로 전달하는 내부 결과다. */
    private sealed interface Decoded {
        /** 검증된 도메인 이벤트다. */
        data class Valid(val event: MessageEvent) : Decoded

        /** 외부에 노출해도 안전한 고정 실패 분류다. */
        data class Invalid(val reason: DeadLetterReason) : Decoded
    }

    private companion object {
        val ZERO_UUID: UUID = UUID(0L, 0L)
        val ZERO_TIME: Instant = Instant.parse("0001-01-01T00:00:00Z")
    }
}
