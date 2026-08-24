package org.example.reactivekafka.adapter.input.web.error

class InvalidMessageRequestException : RuntimeException("key and payload must be non-blank")
