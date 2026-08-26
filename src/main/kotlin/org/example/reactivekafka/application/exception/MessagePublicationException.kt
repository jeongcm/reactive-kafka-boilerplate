package org.example.reactivekafka.application.exception

import java.util.UUID

/** 출력 어댑터가 Kafka 발행을 완료하지 못했을 때 호출 계층으로 전달하는 애플리케이션 예외다. */
class MessagePublicationException(
    val eventId: UUID,
    cause: Throwable,
) : RuntimeException("Message publication failed", cause)
