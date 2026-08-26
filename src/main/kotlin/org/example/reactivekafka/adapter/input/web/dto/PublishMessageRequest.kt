package org.example.reactivekafka.adapter.input.web.dto

/**
 * 메시지 발행 HTTP 요청을 입력 어댑터에서 전달하기 위한 DTO이다.
 *
 * HTTP 표현만 담으며, 유효성 검증과 도메인 메시지 생성 책임은 핸들러와 유스케이스에 둔다.
 */
data class PublishMessageRequest(
    val key: String = "",
    val payload: String = "",
)
