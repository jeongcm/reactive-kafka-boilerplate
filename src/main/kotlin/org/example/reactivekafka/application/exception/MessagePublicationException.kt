package org.example.reactivekafka.application.exception

import java.util.UUID

class MessagePublicationException(
    val eventId: UUID,
    cause: Throwable,
) : RuntimeException("Message publication failed", cause)
