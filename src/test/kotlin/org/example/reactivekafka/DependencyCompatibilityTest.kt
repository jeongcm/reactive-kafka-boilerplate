package org.example.reactivekafka

import org.example.reactivekafka.adapter.input.web.error.GlobalErrorWebExceptionHandler
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.springframework.boot.SpringBootVersion

class DependencyCompatibilityTest {
    @Test
    fun `runs on the required Spring Boot 3 release`() {
        assertEquals("3.5.16", SpringBootVersion.getVersion())
    }

    @Test
    fun `provides Jackson 2 under the com fasterxml namespace`() {
        val objectMapper = Class.forName("com.fasterxml.jackson.databind.ObjectMapper")
        val version = objectMapper.getMethod("version").invoke(objectMapper.getDeclaredConstructor().newInstance())
        val majorVersion = version.javaClass.getMethod("getMajorVersion").invoke(version)

        assertEquals(2, majorVersion)
    }

    @Test
    fun `web JSON boundary uses the Jackson 2 object mapper`() {
        val mapperParameter = GlobalErrorWebExceptionHandler::class.java
            .declaredConstructors
            .single()
            .parameterTypes
            .single()

        assertEquals("com.fasterxml.jackson.databind.ObjectMapper", mapperParameter.name)
    }
}
