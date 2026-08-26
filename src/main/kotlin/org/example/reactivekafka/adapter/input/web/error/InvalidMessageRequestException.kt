package org.example.reactivekafka.adapter.input.web.error

/** HTTP 요청 본문이 메시지 발행 계약을 충족하지 않을 때 입력 어댑터가 발생시키는 예외다. */
class InvalidMessageRequestException : RuntimeException("key and payload must be non-blank")
