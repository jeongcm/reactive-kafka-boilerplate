package org.example.reactivekafka.adapter.input.web.error

import java.time.Instant

/**
 * 예외를 HTTP 클라이언트가 일관되게 처리할 수 있도록 정규화한 오류 응답 본문이다.
 * 입력 어댑터의 세부 예외를 노출하지 않고 상태·코드·경로를 제공한다.
 */
data class ApiErrorResponse(
    val timestamp: Instant,
    val status: Int,
    val code: String,
    val message: String,
    val path: String,
)
