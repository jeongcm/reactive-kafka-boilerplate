# Reactive Kafka Producer Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a Kotlin Spring Boot HTTP API that publishes a message through Reactor Kafka, returns broker acknowledgement metadata, and includes environment-driven MySQL R2DBC configuration.

**Architecture:** Hexagonal Architecture keeps domain and application types independent of HTTP and Kafka. A WebFlux functional input adapter invokes an input port, an application service delegates to an output port, and a Reactor Kafka output adapter maps broker metadata back into a domain result. Spring configuration performs all framework wiring.

**Tech Stack:** Kotlin 2.4.0, Java 21, Gradle 9.6, Spring Boot 4.1.0, Spring WebFlux, Reactor Kafka 1.3.25, Spring Data R2DBC, Asyncer R2DBC MySQL, JUnit 5, MockK, Reactor Test

**Spec:** `docs/superpowers/specs/2026-08-24-reactive-kafka-producer-design.md`

## Global Constraints

- Use WebFlux functional `route + handler`; do not add an annotated controller.
- Keep Spring, HTTP, Kafka, and database types out of `domain`.
- Keep Kafka types out of `application`.
- Publish one independent Kafka record per HTTP request without a Kafka transaction manager.
- Configure Kafka with `acks=all` and idempotence enabled.
- Add MySQL R2DBC dependencies and `spring.r2dbc.*` settings only; do not create repositories, schemas, or outbox code.
- Read all environment-specific addresses and credentials from environment variables.
- Return `201 Created` only after Kafka acknowledges the record.
- Return a common JSON error containing `timestamp`, `status`, `code`, `message`, and `path`.
- Return `400 Bad Request` with `INVALID_REQUEST`, `503 Service Unavailable` with `MESSAGE_PUBLICATION_FAILED`, and `500 Internal Server Error` with `INTERNAL_SERVER_ERROR`.
- Do not expose broker failure details or credentials in HTTP responses.

---

## File Map

- Modify `build.gradle.kts`: apply Spring Boot plugins and declare the minimal managed dependencies.
- Replace `src/main/kotlin/Main.kt`: define the Spring Boot entry point in the root package.
- Create `src/main/resources/application.yaml`: externalize server, Kafka, and R2DBC MySQL settings.
- Create `src/main/kotlin/org/example/reactivekafka/domain/message/Message.kt`: technology-independent outbound message.
- Create `src/main/kotlin/org/example/reactivekafka/domain/message/PublishResult.kt`: technology-independent broker acknowledgement.
- Create `src/main/kotlin/org/example/reactivekafka/application/port/input/PublishMessageUseCase.kt`: inbound application contract.
- Create `src/main/kotlin/org/example/reactivekafka/application/port/output/MessagePublisher.kt`: outbound publication contract.
- Create `src/main/kotlin/org/example/reactivekafka/application/service/PublishMessageService.kt`: generate an event ID and publish the message.
- Create `src/main/kotlin/org/example/reactivekafka/application/exception/MessagePublicationException.kt`: application-owned publication failure.
- Create `src/main/kotlin/org/example/reactivekafka/adapter/output/kafka/ReactorKafkaMessagePublisher.kt`: Reactor Kafka implementation of the output port.
- Create `src/main/kotlin/org/example/reactivekafka/configuration/KafkaProducerProperties.kt`: typed application Kafka settings.
- Create `src/main/kotlin/org/example/reactivekafka/configuration/KafkaProducerConfiguration.kt`: construct `SenderOptions` and the shared `KafkaSender`.
- Create `src/main/kotlin/org/example/reactivekafka/configuration/ApplicationConfiguration.kt`: wire the service to the output adapter.
- Create `src/main/kotlin/org/example/reactivekafka/adapter/input/web/dto/PublishMessageRequest.kt`: HTTP input DTO.
- Create `src/main/kotlin/org/example/reactivekafka/adapter/input/web/dto/PublishMessageResponse.kt`: HTTP success DTO.
- Create `src/main/kotlin/org/example/reactivekafka/adapter/input/web/error/ApiErrorResponse.kt`: common safe HTTP error DTO.
- Create `src/main/kotlin/org/example/reactivekafka/adapter/input/web/error/InvalidMessageRequestException.kt`: typed input validation failure.
- Create `src/main/kotlin/org/example/reactivekafka/adapter/input/web/error/GlobalErrorWebExceptionHandler.kt`: global functional WebFlux exception mapper.
- Create `src/main/kotlin/org/example/reactivekafka/adapter/input/web/handler/MessageHandler.kt`: validation and HTTP response mapping.
- Create `src/main/kotlin/org/example/reactivekafka/adapter/input/web/route/MessageRoute.kt`: functional endpoint declaration.
- Create tests under matching `src/test/kotlin/org/example/reactivekafka/...` packages.
- Create `README.md`: local configuration, architecture, API, testing, and future scope.

---

### Task 1: Spring Boot Bootstrap and External Configuration

**Files:**
- Modify: `build.gradle.kts`
- Replace: `src/main/kotlin/Main.kt`
- Create: `src/main/resources/application.yaml`
- Create: `src/test/kotlin/org/example/reactivekafka/ReactiveKafkaApplicationTest.kt`

**Interfaces:**
- Consumes: Gradle wrapper 9.6.0 and Java toolchain 21 already present in the project.
- Produces: `ReactiveKafkaApplication`, Spring Boot executable tasks, Kafka properties under `app.kafka.producer`, and R2DBC properties under `spring.r2dbc`.

- [ ] **Step 1: Write a failing application bootstrap test**

```kotlin
package org.example.reactivekafka

import org.junit.jupiter.api.Test
import org.springframework.boot.test.context.SpringBootTest

@SpringBootTest(properties = [
    "spring.r2dbc.url=r2dbc:mysql://localhost:3306/reactive_kafka",
    "app.kafka.producer.bootstrap-servers=localhost:9092"
])
class ReactiveKafkaApplicationTest {
    @Test
    fun contextLoads() = Unit
}
```

- [ ] **Step 2: Run the test and verify the project cannot provide a Spring Boot application context**

Run: `./gradlew test --tests org.example.reactivekafka.ReactiveKafkaApplicationTest`

Expected: FAIL because the Spring Boot plugin, managed dependency versions, and application class are absent.

- [ ] **Step 3: Replace the Gradle build with managed Spring Boot dependencies**

```kotlin
plugins {
    kotlin("jvm") version "2.4.0"
    kotlin("plugin.spring") version "2.4.0"
    id("org.springframework.boot") version "4.1.0"
    id("io.spring.dependency-management") version "1.1.7"
}

group = "org.example"
version = "1.0-SNAPSHOT"

repositories { mavenCentral() }

dependencies {
    implementation("org.springframework.boot:spring-boot-starter-webflux")
    implementation("org.springframework.boot:spring-boot-starter-data-r2dbc")
    implementation("com.fasterxml.jackson.module:jackson-module-kotlin")
    implementation("org.jetbrains.kotlin:kotlin-reflect")
    implementation("io.projectreactor.kafka:reactor-kafka:1.3.25")
    runtimeOnly("io.asyncer:r2dbc-mysql")

    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testImplementation("io.projectreactor:reactor-test")
    testImplementation("io.mockk:mockk:1.14.0")
}

kotlin {
    jvmToolchain(21)
    compilerOptions.freeCompilerArgs.add("-Xannotation-default-target=param-property")
}

tasks.test { useJUnitPlatform() }
```

- [ ] **Step 4: Replace the sample main function with the Boot entry point**

```kotlin
package org.example.reactivekafka

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication

@SpringBootApplication
class ReactiveKafkaApplication

fun main(args: Array<String>) {
    runApplication<ReactiveKafkaApplication>(*args)
}
```

- [ ] **Step 5: Add environment-driven YAML configuration**

```yaml
server:
  port: ${SERVER_PORT:8080}

spring:
  application:
    name: reactive-kafka
  r2dbc:
    url: ${R2DBC_URL:r2dbc:mysql://localhost:3306/reactive_kafka}
    username: ${R2DBC_USERNAME:reactive_kafka}
    password: ${R2DBC_PASSWORD:reactive_kafka}

app:
  kafka:
    producer:
      bootstrap-servers: ${KAFKA_BOOTSTRAP_SERVERS:localhost:9092}
      topic: ${KAFKA_TOPIC:reactive-messages}
      client-id: ${KAFKA_CLIENT_ID:reactive-kafka-producer}
```

- [ ] **Step 6: Run the bootstrap test**

Run: `./gradlew test --tests org.example.reactivekafka.ReactiveKafkaApplicationTest`

Expected: PASS without connecting to MySQL or Kafka because both clients initialize lazily.

- [ ] **Step 7: Record the change when Git becomes available**

```bash
git add build.gradle.kts src/main src/test/kotlin/org/example/reactivekafka/ReactiveKafkaApplicationTest.kt
git commit -m "build: bootstrap reactive kafka application"
```

Skip this step in the current directory because it is not a Git repository.

---

### Task 2: Domain Model and Application Ports

**Files:**
- Create: `src/main/kotlin/org/example/reactivekafka/domain/message/Message.kt`
- Create: `src/main/kotlin/org/example/reactivekafka/domain/message/PublishResult.kt`
- Create: `src/main/kotlin/org/example/reactivekafka/application/port/input/PublishMessageUseCase.kt`
- Create: `src/main/kotlin/org/example/reactivekafka/application/port/output/MessagePublisher.kt`
- Create: `src/main/kotlin/org/example/reactivekafka/application/service/PublishMessageService.kt`
- Create: `src/test/kotlin/org/example/reactivekafka/application/service/PublishMessageServiceTest.kt`

**Interfaces:**
- Consumes: `MessagePublisher.publish(message: Message): Mono<PublishResult>`.
- Produces: `PublishMessageUseCase.publish(key: String, payload: String): Mono<PublishResult>` and immutable `Message`/`PublishResult` domain types.

- [ ] **Step 1: Write the failing application service test**

```kotlin
package org.example.reactivekafka.application.service

import io.mockk.every
import io.mockk.mockk
import io.mockk.slot
import io.mockk.verify
import org.example.reactivekafka.application.port.output.MessagePublisher
import org.example.reactivekafka.domain.message.Message
import org.example.reactivekafka.domain.message.PublishResult
import org.junit.jupiter.api.Test
import reactor.core.publisher.Mono
import reactor.test.StepVerifier
import java.util.UUID
import kotlin.test.assertEquals

class PublishMessageServiceTest {
    private val publisher = mockk<MessagePublisher>()
    private val service = PublishMessageService(publisher)

    @Test
    fun `creates an event id and delegates publication`() {
        val message = slot<Message>()
        every { publisher.publish(capture(message)) } answers {
            Mono.just(PublishResult(message.captured.eventId, "messages", 1, 42L))
        }

        StepVerifier.create(service.publish("customer-1", "hello"))
            .assertNext { result ->
                assertEquals(message.captured.eventId, result.eventId)
                assertEquals("messages", result.topic)
                assertEquals(1, result.partition)
                assertEquals(42L, result.offset)
            }
            .verifyComplete()

        assertEquals("customer-1", message.captured.key)
        assertEquals("hello", message.captured.payload)
        verify(exactly = 1) { publisher.publish(any()) }
    }
}
```

- [ ] **Step 2: Run the test and verify missing application types**

Run: `./gradlew test --tests org.example.reactivekafka.application.service.PublishMessageServiceTest`

Expected: FAIL at test compilation because the domain types, ports, and service do not exist.

- [ ] **Step 3: Add domain types**

```kotlin
package org.example.reactivekafka.domain.message

import java.util.UUID

data class Message(
    val eventId: UUID,
    val key: String,
    val payload: String,
)
```

```kotlin
package org.example.reactivekafka.domain.message

import java.util.UUID

data class PublishResult(
    val eventId: UUID,
    val topic: String,
    val partition: Int,
    val offset: Long,
)
```

- [ ] **Step 4: Add input and output ports**

```kotlin
package org.example.reactivekafka.application.port.input

import org.example.reactivekafka.domain.message.PublishResult
import reactor.core.publisher.Mono

fun interface PublishMessageUseCase {
    fun publish(key: String, payload: String): Mono<PublishResult>
}
```

```kotlin
package org.example.reactivekafka.application.port.output

import org.example.reactivekafka.domain.message.Message
import org.example.reactivekafka.domain.message.PublishResult
import reactor.core.publisher.Mono

fun interface MessagePublisher {
    fun publish(message: Message): Mono<PublishResult>
}
```

- [ ] **Step 5: Implement the application service**

```kotlin
package org.example.reactivekafka.application.service

import org.example.reactivekafka.application.port.input.PublishMessageUseCase
import org.example.reactivekafka.application.port.output.MessagePublisher
import org.example.reactivekafka.domain.message.Message
import org.example.reactivekafka.domain.message.PublishResult
import reactor.core.publisher.Mono
import java.util.UUID

class PublishMessageService(
    private val publisher: MessagePublisher,
) : PublishMessageUseCase {
    override fun publish(key: String, payload: String): Mono<PublishResult> =
        publisher.publish(Message(UUID.randomUUID(), key, payload))
}
```

- [ ] **Step 6: Run the service test**

Run: `./gradlew test --tests org.example.reactivekafka.application.service.PublishMessageServiceTest`

Expected: PASS.

- [ ] **Step 7: Record the change when Git becomes available**

```bash
git add src/main/kotlin/org/example/reactivekafka/domain src/main/kotlin/org/example/reactivekafka/application src/test/kotlin/org/example/reactivekafka/application
git commit -m "feat: add message publication use case"
```

Skip this step in the current directory because it is not a Git repository.

---

### Task 3: Reactor Kafka Output Adapter and Configuration

**Files:**
- Create: `src/main/kotlin/org/example/reactivekafka/application/exception/MessagePublicationException.kt`
- Create: `src/main/kotlin/org/example/reactivekafka/adapter/output/kafka/ReactorKafkaMessagePublisher.kt`
- Create: `src/main/kotlin/org/example/reactivekafka/configuration/KafkaProducerProperties.kt`
- Create: `src/main/kotlin/org/example/reactivekafka/configuration/KafkaProducerConfiguration.kt`
- Create: `src/main/kotlin/org/example/reactivekafka/configuration/ApplicationConfiguration.kt`
- Create: `src/test/kotlin/org/example/reactivekafka/adapter/output/kafka/ReactorKafkaMessagePublisherTest.kt`
- Create: `src/test/kotlin/org/example/reactivekafka/configuration/KafkaProducerConfigurationTest.kt`

**Interfaces:**
- Consumes: `Message`, `PublishResult`, and `MessagePublisher` from Task 2.
- Produces: `ReactorKafkaMessagePublisher(sender, topic)`, `MessagePublicationException`, `KafkaProducerProperties`, and Spring beans for `KafkaSender<String, String>` and `PublishMessageUseCase`.

- [ ] **Step 1: Write failing adapter success and failure tests**

```kotlin
package org.example.reactivekafka.adapter.output.kafka

import io.mockk.every
import io.mockk.mockk
import org.apache.kafka.clients.producer.RecordMetadata
import org.apache.kafka.common.TopicPartition
import org.example.reactivekafka.application.exception.MessagePublicationException
import org.example.reactivekafka.domain.message.Message
import org.junit.jupiter.api.Test
import reactor.core.publisher.Flux
import reactor.kafka.sender.KafkaSender
import reactor.kafka.sender.SenderResult
import reactor.test.StepVerifier
import java.util.UUID
import kotlin.test.assertEquals

class ReactorKafkaMessagePublisherTest {
    private val sender = mockk<KafkaSender<String, String>>()
    private val publisher = ReactorKafkaMessagePublisher(sender, "messages")

    @Test
    fun `maps acknowledged record metadata to publish result`() {
        val senderResult = mockk<SenderResult<UUID>>()
        val eventId = UUID.randomUUID()
        every { senderResult.exception() } returns null
        every { senderResult.correlationMetadata() } returns eventId
        every { senderResult.recordMetadata() } returns
            RecordMetadata(TopicPartition("messages", 2), 9L, 0, 0L, 0, 0)
        every { sender.send<UUID>(any()) } returns Flux.just(senderResult)

        StepVerifier.create(publisher.publish(Message(eventId, "key", "payload")))
            .assertNext { result ->
                assertEquals(eventId, result.eventId)
                assertEquals("messages", result.topic)
                assertEquals(2, result.partition)
                assertEquals(9L, result.offset)
            }
            .verifyComplete()
    }

    @Test
    fun `turns sender failure into application publication exception`() {
        val senderResult = mockk<SenderResult<UUID>>()
        every { senderResult.exception() } returns IllegalStateException("broker unavailable")
        every { sender.send<UUID>(any()) } returns Flux.just(senderResult)

        StepVerifier.create(publisher.publish(Message(UUID.randomUUID(), "key", "payload")))
            .expectError(MessagePublicationException::class.java)
            .verify()
    }
}
```

- [ ] **Step 2: Run the adapter test and verify missing implementation**

Run: `./gradlew test --tests org.example.reactivekafka.adapter.output.kafka.ReactorKafkaMessagePublisherTest`

Expected: FAIL at test compilation because the Kafka adapter does not exist.

- [ ] **Step 3: Implement the adapter exception and publisher**

```kotlin
package org.example.reactivekafka.application.exception

import java.util.UUID

class MessagePublicationException(
    val eventId: UUID,
    cause: Throwable,
) : RuntimeException("Message publication failed", cause)
```

```kotlin
package org.example.reactivekafka.adapter.output.kafka

import org.apache.kafka.clients.producer.ProducerRecord
import org.example.reactivekafka.application.exception.MessagePublicationException
import org.example.reactivekafka.application.port.output.MessagePublisher
import org.example.reactivekafka.domain.message.Message
import org.example.reactivekafka.domain.message.PublishResult
import org.slf4j.LoggerFactory
import reactor.core.publisher.Mono
import reactor.kafka.sender.KafkaSender
import reactor.kafka.sender.SenderRecord

class ReactorKafkaMessagePublisher(
    private val sender: KafkaSender<String, String>,
    private val topic: String,
) : MessagePublisher {
    private val logger = LoggerFactory.getLogger(javaClass)

    override fun publish(message: Message): Mono<PublishResult> {
        val record = SenderRecord.create(
            ProducerRecord(topic, message.key, message.payload),
            message.eventId,
        )
        return sender.send(Mono.just(record))
            .single()
            .flatMap { result ->
                result.exception()?.let { cause ->
                    logger.error("Message publication failed: eventId={}", message.eventId, cause)
                    Mono.error(MessagePublicationException(message.eventId, cause))
                }
                    ?: Mono.just(
                        PublishResult(
                            eventId = result.correlationMetadata(),
                            topic = result.recordMetadata().topic(),
                            partition = result.recordMetadata().partition(),
                            offset = result.recordMetadata().offset(),
                        ),
                    )
            }
            .onErrorMap({ it !is MessagePublicationException }) { cause ->
                logger.error("Message publication failed: eventId={}", message.eventId, cause)
                MessagePublicationException(message.eventId, cause)
            }
    }
}
```

- [ ] **Step 4: Run the adapter tests**

Run: `./gradlew test --tests org.example.reactivekafka.adapter.output.kafka.ReactorKafkaMessagePublisherTest`

Expected: PASS.

- [ ] **Step 5: Write a failing configuration test for safety properties**

```kotlin
package org.example.reactivekafka.configuration

import org.apache.kafka.clients.producer.ProducerConfig
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals

class KafkaProducerConfigurationTest {
    @Test
    fun `producer options require all acknowledgements and idempotence`() {
        val properties = KafkaProducerProperties("desktop:9092", "messages", "test-client")
        val options = KafkaProducerConfiguration().senderOptions(properties)

        assertEquals("all", options.producerProperties()[ProducerConfig.ACKS_CONFIG])
        assertEquals(true, options.producerProperties()[ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG])
    }
}
```

- [ ] **Step 6: Run the configuration test and verify missing properties/configuration**

Run: `./gradlew test --tests org.example.reactivekafka.configuration.KafkaProducerConfigurationTest`

Expected: FAIL at test compilation because the configuration types do not exist.

- [ ] **Step 7: Add typed properties and Kafka sender configuration**

```kotlin
package org.example.reactivekafka.configuration

import org.springframework.boot.context.properties.ConfigurationProperties

@ConfigurationProperties("app.kafka.producer")
data class KafkaProducerProperties(
    val bootstrapServers: String,
    val topic: String,
    val clientId: String,
)
```

```kotlin
package org.example.reactivekafka.configuration

import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.common.serialization.StringSerializer
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import reactor.kafka.sender.KafkaSender
import reactor.kafka.sender.SenderOptions

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(KafkaProducerProperties::class)
class KafkaProducerConfiguration {
    @Bean
    fun senderOptions(properties: KafkaProducerProperties): SenderOptions<String, String> =
        SenderOptions.create<String, String>(
            mapOf(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG to properties.bootstrapServers,
                ProducerConfig.CLIENT_ID_CONFIG to properties.clientId,
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG to StringSerializer::class.java,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG to StringSerializer::class.java,
                ProducerConfig.ACKS_CONFIG to "all",
                ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG to true,
            ),
        )

    @Bean(destroyMethod = "close")
    fun kafkaSender(options: SenderOptions<String, String>): KafkaSender<String, String> =
        KafkaSender.create(options)
}
```

- [ ] **Step 8: Add explicit application wiring**

```kotlin
package org.example.reactivekafka.configuration

import org.example.reactivekafka.adapter.output.kafka.ReactorKafkaMessagePublisher
import org.example.reactivekafka.application.port.input.PublishMessageUseCase
import org.example.reactivekafka.application.port.output.MessagePublisher
import org.example.reactivekafka.application.service.PublishMessageService
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import reactor.kafka.sender.KafkaSender

@Configuration(proxyBeanMethods = false)
class ApplicationConfiguration {
    @Bean
    fun messagePublisher(
        sender: KafkaSender<String, String>,
        properties: KafkaProducerProperties,
    ): MessagePublisher = ReactorKafkaMessagePublisher(sender, properties.topic)

    @Bean
    fun publishMessageUseCase(publisher: MessagePublisher): PublishMessageUseCase =
        PublishMessageService(publisher)
}
```

- [ ] **Step 9: Run Kafka adapter, configuration, and context tests**

Run: `./gradlew test --tests '*Kafka*' --tests org.example.reactivekafka.ReactiveKafkaApplicationTest`

Expected: PASS and no network connection attempts.

- [ ] **Step 10: Record the change when Git becomes available**

```bash
git add src/main/kotlin/org/example/reactivekafka/adapter/output src/main/kotlin/org/example/reactivekafka/configuration src/test/kotlin/org/example/reactivekafka/adapter/output src/test/kotlin/org/example/reactivekafka/configuration
git commit -m "feat: add reactor kafka output adapter"
```

Skip this step in the current directory because it is not a Git repository.

---

### Task 4: Functional WebFlux Input Adapter

**Files:**
- Create: `src/main/kotlin/org/example/reactivekafka/adapter/input/web/dto/PublishMessageRequest.kt`
- Create: `src/main/kotlin/org/example/reactivekafka/adapter/input/web/dto/PublishMessageResponse.kt`
- Create: `src/main/kotlin/org/example/reactivekafka/adapter/input/web/error/ApiErrorResponse.kt`
- Create: `src/main/kotlin/org/example/reactivekafka/adapter/input/web/error/InvalidMessageRequestException.kt`
- Create: `src/main/kotlin/org/example/reactivekafka/adapter/input/web/error/GlobalErrorWebExceptionHandler.kt`
- Create: `src/main/kotlin/org/example/reactivekafka/adapter/input/web/handler/MessageHandler.kt`
- Create: `src/main/kotlin/org/example/reactivekafka/adapter/input/web/route/MessageRoute.kt`
- Create: `src/test/kotlin/org/example/reactivekafka/adapter/input/web/route/MessageRouteTest.kt`
- Create: `src/test/kotlin/org/example/reactivekafka/adapter/input/web/error/GlobalErrorWebExceptionHandlerTest.kt`

**Interfaces:**
- Consumes: `PublishMessageUseCase.publish(key: String, payload: String): Mono<PublishResult>` and application-owned `MessagePublicationException`.
- Produces: `POST /api/v1/messages`, `201` success response, and one global JSON error format for `400`, `503`, and `500` responses.

- [ ] **Step 1: Write a failing route success test**

```kotlin
package org.example.reactivekafka.adapter.input.web.route

import io.mockk.every
import io.mockk.mockk
import org.example.reactivekafka.adapter.input.web.handler.MessageHandler
import org.example.reactivekafka.application.port.input.PublishMessageUseCase
import org.example.reactivekafka.domain.message.PublishResult
import org.junit.jupiter.api.Test
import org.springframework.test.web.reactive.server.WebTestClient
import reactor.core.publisher.Mono
import java.util.UUID

class MessageRouteTest {
    private val useCase = mockk<PublishMessageUseCase>()
    private val client = WebTestClient.bindToRouterFunction(MessageRoute(MessageHandler(useCase)).routes()).build()

    @Test
    fun `returns broker metadata after publication`() {
        val eventId = UUID.randomUUID()
        every { useCase.publish("customer-1", "hello") } returns
            Mono.just(PublishResult(eventId, "messages", 0, 11L))

        client.post().uri("/api/v1/messages")
            .bodyValue(mapOf("key" to "customer-1", "payload" to "hello"))
            .exchange()
            .expectStatus().isCreated
            .expectBody()
            .jsonPath("$.eventId").isEqualTo(eventId.toString())
            .jsonPath("$.topic").isEqualTo("messages")
            .jsonPath("$.partition").isEqualTo(0)
            .jsonPath("$.offset").isEqualTo(11)
    }

}
```

- [ ] **Step 2: Run the route tests and verify missing web adapter types**

Run: `./gradlew test --tests org.example.reactivekafka.adapter.input.web.route.MessageRouteTest`

Expected: FAIL at test compilation because DTO, handler, and route types do not exist.

- [ ] **Step 3: Add request and success response DTOs**

```kotlin
package org.example.reactivekafka.adapter.input.web.dto

data class PublishMessageRequest(val key: String = "", val payload: String = "")
```

```kotlin
package org.example.reactivekafka.adapter.input.web.dto

import org.example.reactivekafka.domain.message.PublishResult
import java.util.UUID

data class PublishMessageResponse(
    val eventId: UUID,
    val topic: String,
    val partition: Int,
    val offset: Long,
) {
    companion object {
        fun from(result: PublishResult) = PublishMessageResponse(
            result.eventId,
            result.topic,
            result.partition,
            result.offset,
        )
    }
}
```

- [ ] **Step 4: Implement a handler that throws typed errors instead of formatting them**

```kotlin
package org.example.reactivekafka.adapter.input.web.handler

import org.example.reactivekafka.adapter.input.web.dto.PublishMessageRequest
import org.example.reactivekafka.adapter.input.web.dto.PublishMessageResponse
import org.example.reactivekafka.adapter.input.web.error.InvalidMessageRequestException
import org.example.reactivekafka.application.port.input.PublishMessageUseCase
import org.springframework.http.HttpStatus
import org.springframework.http.MediaType
import org.springframework.web.reactive.function.server.ServerRequest
import org.springframework.web.reactive.function.server.ServerResponse
import reactor.core.publisher.Mono

class MessageHandler(private val useCase: PublishMessageUseCase) {
    fun publish(request: ServerRequest): Mono<ServerResponse> =
        request.bodyToMono(PublishMessageRequest::class.java)
            .flatMap { body ->
                if (body.key.isBlank() || body.payload.isBlank()) {
                    Mono.error(InvalidMessageRequestException())
                } else {
                    useCase.publish(body.key, body.payload)
                        .flatMap { result ->
                            ServerResponse.status(HttpStatus.CREATED)
                                .contentType(MediaType.APPLICATION_JSON)
                                .bodyValue(PublishMessageResponse.from(result))
                        }
                }
            }
            .switchIfEmpty(Mono.error(InvalidMessageRequestException()))
}
```

- [ ] **Step 5: Implement the functional route and Spring bean declaration**

```kotlin
package org.example.reactivekafka.adapter.input.web.route

import org.example.reactivekafka.adapter.input.web.handler.MessageHandler
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.http.MediaType
import org.springframework.web.reactive.function.server.RouterFunction
import org.springframework.web.reactive.function.server.ServerResponse
import org.springframework.web.reactive.function.server.router

@Configuration(proxyBeanMethods = false)
class MessageRoute(private val handler: MessageHandler) {
    @Bean
    fun routes(): RouterFunction<ServerResponse> = router {
        accept(MediaType.APPLICATION_JSON).nest {
            POST("/api/v1/messages", handler::publish)
        }
    }
}
```

- [ ] **Step 6: Add the handler bean to application configuration**

Add this exact bean to `ApplicationConfiguration`:

```kotlin
@Bean
fun messageHandler(useCase: PublishMessageUseCase): MessageHandler = MessageHandler(useCase)
```

- [ ] **Step 7: Run the success route test**

Run: `./gradlew test --tests org.example.reactivekafka.adapter.input.web.route.MessageRouteTest`

Expected: PASS for the acknowledged publication case.

- [ ] **Step 8: Write failing unit tests for the global common error response**

Use `MockServerWebExchange.from(MockServerHttpRequest.post("/api/v1/messages").build())`, invoke `GlobalErrorWebExceptionHandler.handle(exchange, exception)`, and decode `exchange.response.bodyAsString`. Add these three assertions:

```kotlin
assertError(InvalidMessageRequestException(), 400, "INVALID_REQUEST")
assertError(MessagePublicationException(UUID.randomUUID(), IllegalStateException("broker")), 503, "MESSAGE_PUBLICATION_FAILED")
assertError(IllegalStateException("secret internal detail"), 500, "INTERNAL_SERVER_ERROR")
```

For every case assert the JSON fields `timestamp`, `status`, `code`, `message`, and `path`; also assert that the `500` body does not contain `secret internal detail`.

Run: `./gradlew test --tests org.example.reactivekafka.adapter.input.web.error.GlobalErrorWebExceptionHandlerTest`

Expected: FAIL because the common response and global handler do not exist.

- [ ] **Step 9: Add the common response, validation exception, and global functional error handler**

```kotlin
package org.example.reactivekafka.adapter.input.web.error

import java.time.Instant

data class ApiErrorResponse(
    val timestamp: Instant,
    val status: Int,
    val code: String,
    val message: String,
    val path: String,
)
```

```kotlin
package org.example.reactivekafka.adapter.input.web.error

class InvalidMessageRequestException : RuntimeException("key and payload must be non-blank")
```

```kotlin
package org.example.reactivekafka.adapter.input.web.error

import com.fasterxml.jackson.databind.ObjectMapper
import org.example.reactivekafka.application.exception.MessagePublicationException
import org.slf4j.LoggerFactory
import org.springframework.core.Ordered
import org.springframework.core.annotation.Order
import org.springframework.core.codec.DecodingException
import org.springframework.http.HttpStatus
import org.springframework.http.MediaType
import org.springframework.stereotype.Component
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
        if (exchange.response.isCommitted) return Mono.error(exception)

        val (status, code, message) = when (exception) {
            is InvalidMessageRequestException,
            is DecodingException,
            is ServerWebInputException -> Triple(HttpStatus.BAD_REQUEST, "INVALID_REQUEST", "key and payload must be non-blank")
            is MessagePublicationException -> Triple(HttpStatus.SERVICE_UNAVAILABLE, "MESSAGE_PUBLICATION_FAILED", "Message publication is temporarily unavailable")
            else -> Triple(HttpStatus.INTERNAL_SERVER_ERROR, "INTERNAL_SERVER_ERROR", "An unexpected error occurred")
        }

        logger.error("Request failed: path={}, code={}", exchange.request.path, code, exception)
        val response = ApiErrorResponse(Instant.now(), status.value(), code, message, exchange.request.path.value())
        val bytes = objectMapper.writeValueAsBytes(response)
        exchange.response.statusCode = status
        exchange.response.headers.contentType = MediaType.APPLICATION_JSON
        return exchange.response.writeWith(Mono.just(exchange.response.bufferFactory().wrap(bytes)))
    }
}
```

- [ ] **Step 10: Run global error handler tests**

Run: `./gradlew test --tests org.example.reactivekafka.adapter.input.web.error.GlobalErrorWebExceptionHandlerTest`

Expected: PASS for common `400`, `503`, and sanitized `500` responses.

- [ ] **Step 11: Add application-context WebTestClient coverage for propagated errors**

Create `MessageErrorIntegrationTest` with a WebFlux application context so the registered `WebExceptionHandler` participates in the functional endpoint chain:

```kotlin
private val useCase = mockk<PublishMessageUseCase>()
private lateinit var context: AnnotationConfigApplicationContext
private lateinit var client: WebTestClient

@BeforeEach
fun setUp() {
    context = AnnotationConfigApplicationContext().apply {
        register(WebFluxTestConfiguration::class.java)
        registerBean(PublishMessageUseCase::class.java) { useCase }
        registerBean(MessageHandler::class.java) { MessageHandler(useCase) }
        registerBean(MessageRoute::class.java) { MessageRoute(getBean(MessageHandler::class.java)) }
        registerBean(GlobalErrorWebExceptionHandler::class.java) {
            GlobalErrorWebExceptionHandler(getBean(ObjectMapper::class.java))
        }
        refresh()
    }
    client = WebTestClient.bindToApplicationContext(context).build()
}

@AfterEach
fun tearDown() = context.close()

@Configuration(proxyBeanMethods = false)
@EnableWebFlux
class WebFluxTestConfiguration {
    @Bean
    fun objectMapper(): ObjectMapper = jacksonObjectMapper().findAndRegisterModules()
}
```

Add these two tests:

```kotlin
@Test
fun `blank input uses the common bad request format`() {
    client.post().uri("/api/v1/messages")
        .bodyValue(mapOf("key" to " ", "payload" to "hello"))
        .exchange()
        .expectStatus().isBadRequest
        .expectBody()
        .jsonPath("$.timestamp").exists()
        .jsonPath("$.status").isEqualTo(400)
        .jsonPath("$.code").isEqualTo("INVALID_REQUEST")
        .jsonPath("$.message").isEqualTo("key and payload must be non-blank")
        .jsonPath("$.path").isEqualTo("/api/v1/messages")
}

@Test
fun `publication failure uses the common unavailable format`() {
    every { useCase.publish("customer-1", "hello") } returns
        Mono.error(MessagePublicationException(UUID.randomUUID(), IllegalStateException("broker")))

    client.post().uri("/api/v1/messages")
        .bodyValue(mapOf("key" to "customer-1", "payload" to "hello"))
        .exchange()
        .expectStatus().isEqualTo(503)
        .expectBody()
        .jsonPath("$.timestamp").exists()
        .jsonPath("$.status").isEqualTo(503)
        .jsonPath("$.code").isEqualTo("MESSAGE_PUBLICATION_FAILED")
        .jsonPath("$.message").isEqualTo("Message publication is temporarily unavailable")
        .jsonPath("$.path").isEqualTo("/api/v1/messages")
}
```

- [ ] **Step 12: Run all web tests and the application context test**

Run: `./gradlew test --tests 'org.example.reactivekafka.adapter.input.web.*' --tests org.example.reactivekafka.ReactiveKafkaApplicationTest`

Expected: PASS.

- [ ] **Step 13: Record the change when Git becomes available**

```bash
git add src/main/kotlin/org/example/reactivekafka/adapter/input src/main/kotlin/org/example/reactivekafka/configuration/ApplicationConfiguration.kt src/test/kotlin/org/example/reactivekafka/adapter/input
git commit -m "feat: expose functional message publish api"
```

Skip this step in the current directory because it is not a Git repository.

---

### Task 5: README and Full Verification

**Files:**
- Create: `README.md`
- Modify tests or implementation only when verification exposes a defect.

**Interfaces:**
- Consumes: the working HTTP API and environment variables from Tasks 1-4.
- Produces: complete operator/developer documentation and a verified Gradle build.

- [ ] **Step 1: Write the README with executable setup instructions**

The README must contain these exact configuration names and API shape:

```markdown
# Reactive Kafka Producer

## Environment variables

| Variable | Default | Purpose |
|---|---|---|
| `SERVER_PORT` | `8080` | HTTP server port |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Desktop Kafka broker address |
| `KAFKA_TOPIC` | `reactive-messages` | Destination topic |
| `KAFKA_CLIENT_ID` | `reactive-kafka-producer` | Producer client ID |
| `R2DBC_URL` | `r2dbc:mysql://localhost:3306/reactive_kafka` | Future MySQL R2DBC connection |
| `R2DBC_USERNAME` | `reactive_kafka` | Future MySQL username |
| `R2DBC_PASSWORD` | `reactive_kafka` | Future MySQL password |

## Run

```bash
export KAFKA_BOOTSTRAP_SERVERS=192.168.0.20:9092
export KAFKA_TOPIC=reactive-messages
./gradlew bootRun
```

## Publish a message

```bash
curl -i -X POST http://localhost:8080/api/v1/messages \
  -H 'Content-Type: application/json' \
  -d '{"key":"customer-1","payload":"hello kafka"}'
```
```

Also document the Hexagonal package tree, `201` response example, `400` and `503` behavior, `./gradlew test`, `./gradlew build`, the fact that MySQL connectivity is configured but unused, and the future consumer/outbox boundary.

- [ ] **Step 2: Verify tests from a clean Gradle execution**

Run: `./gradlew clean test`

Expected: BUILD SUCCESSFUL with all tests passing.

- [ ] **Step 3: Verify the executable artifact**

Run: `./gradlew build`

Expected: BUILD SUCCESSFUL and an executable Spring Boot jar under `build/libs/`.

- [ ] **Step 4: Inspect dependency resolution for duplicate or unmanaged Kafka clients**

Run: `./gradlew dependencyInsight --dependency kafka-clients --configuration runtimeClasspath`

Expected: one selected `kafka-clients` version with no unresolved modules.

- [ ] **Step 5: Inspect the final source tree and scan for accidental secrets or deferred markers**

Run: `rg -n '[T]ODO|[T]BD|password:\s*[^$]|bootstrap-servers:\s*[^$]' src README.md`

Expected: no unfinished placeholder markers and no hard-coded environment-specific credentials or broker addresses beyond documented safe local defaults.

- [ ] **Step 6: Record the completed feature when Git becomes available**

```bash
git add README.md build.gradle.kts src docs/superpowers
git commit -m "docs: document reactive kafka producer"
```

Skip this step in the current directory because it is not a Git repository.
