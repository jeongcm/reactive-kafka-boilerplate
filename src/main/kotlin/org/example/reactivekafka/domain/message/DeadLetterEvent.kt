package org.example.reactivekafka.domain.message

/** 원문이나 키를 복사하지 않고 잘못된 입력의 안전한 분류와 위치만 전달하는 DLT 이벤트다. */
data class DeadLetterEvent(
    val reason: DeadLetterReason,
    val sourceTopic: String,
    val sourcePartition: Int,
    val sourceOffset: Long,
)

/** 소비 입력을 DLT로 보낸 원인을 민감정보 없는 고정 코드로 표현한다. */
enum class DeadLetterReason {
    /** JSON 문법 자체가 올바르지 않음을 나타낸다. */
    INVALID_JSON,

    /** JSON 문법은 맞지만 이벤트 스키마나 필수 값이 유효하지 않음을 나타낸다. */
    VALIDATION_FAILED,
}
