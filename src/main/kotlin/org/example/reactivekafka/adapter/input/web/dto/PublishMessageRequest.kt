package org.example.reactivekafka.adapter.input.web.dto

data class PublishMessageRequest(
    val key: String = "",
    val payload: String = "",
)
