package org.example.reactivekafka.application.exception

/** 동일한 원본 이벤트 ID가 이전 저장 내용과 다른 의미로 재전달됐음을 알리는 애플리케이션 예외다. */
class IdempotencyConflictException(cause: Throwable) :
    RuntimeException("동일한 source event ID에 다른 메시지 의미가 이미 저장되어 있습니다", cause)
