package org.example.reactivekafka.adapter.input.web.error

import com.fasterxml.jackson.databind.ObjectMapper
import org.example.reactivekafka.application.exception.MessagePublicationException
import org.slf4j.LoggerFactory
import org.springframework.core.Ordered
import org.springframework.core.annotation.Order
import org.springframework.core.codec.DecodingException
import org.springframework.http.HttpStatus
import org.springframework.http.HttpStatusCode
import org.springframework.http.MediaType
import org.springframework.stereotype.Component
import org.springframework.web.ErrorResponseException
import org.springframework.web.server.ServerWebExchange
import org.springframework.web.server.ServerWebInputException
import org.springframework.web.server.WebExceptionHandler
import reactor.core.publisher.Mono
import java.time.Instant

@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
class GlobalErrorWebExceptionHandler(
    private val objectMapper: ObjectMapper,
) : WebExceptionHandler {
    private val logger = LoggerFactory.getLogger(javaClass)

    override fun handle(exchange: ServerWebExchange, exception: Throwable): Mono<Void> {
        if (exchange.response.isCommitted) {
            return Mono.error(exception)
        }

        val error = mapError(exception)
        logger.error(
            "Request failed: path={}, code={}, exceptionType={}",
            exchange.request.path.value(),
            error.code,
            exception.javaClass.name,
        )

        val response = ApiErrorResponse(
            timestamp = Instant.now(),
            status = error.status.value(),
            code = error.code,
            message = error.message,
            path = exchange.request.path.value(),
        )
        val bytes = objectMapper.writeValueAsBytes(response)

        exchange.response.statusCode = error.status
        exchange.response.headers.contentType = MediaType.APPLICATION_JSON
        return exchange.response.writeWith(
            Mono.just(exchange.response.bufferFactory().wrap(bytes)),
        )
    }

    private fun mapError(exception: Throwable): ErrorMapping = when (exception) {
        is InvalidMessageRequestException,
        is DecodingException,
        is ServerWebInputException,
        -> ErrorMapping(
            status = HttpStatus.BAD_REQUEST,
            code = "INVALID_REQUEST",
            message = "key and payload must be non-blank",
        )

        is MessagePublicationException -> ErrorMapping(
            status = HttpStatus.SERVICE_UNAVAILABLE,
            code = "MESSAGE_PUBLICATION_FAILED",
            message = "Message publication is temporarily unavailable",
        )

        is ErrorResponseException -> mapFrameworkError(exception.statusCode)

        else -> ErrorMapping(
            status = HttpStatus.INTERNAL_SERVER_ERROR,
            code = "INTERNAL_SERVER_ERROR",
            message = "An unexpected error occurred",
        )
    }

    private fun mapFrameworkError(statusCode: HttpStatusCode): ErrorMapping {
        if (statusCode.is5xxServerError) {
            return ErrorMapping(
                status = statusCode,
                code = "INTERNAL_SERVER_ERROR",
                message = "An unexpected error occurred",
            )
        }

        val status = HttpStatus.resolve(statusCode.value())
        return if (status != null) {
            ErrorMapping(
                status = status,
                code = status.name,
                message = status.reasonPhrase,
            )
        } else {
            ErrorMapping(
                status = statusCode,
                code = "HTTP_${statusCode.value()}",
                message = "HTTP request failed",
            )
        }
    }

    private data class ErrorMapping(
        val status: HttpStatusCode,
        val code: String,
        val message: String,
    )
}
