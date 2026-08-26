package org.example.reactivekafka.configuration

import com.fasterxml.jackson.databind.ObjectMapper
import io.r2dbc.spi.ConnectionFactory
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.springframework.boot.test.context.runner.ApplicationContextRunner
import org.springframework.transaction.reactive.TransactionalOperator

class MysqlConfigurationTest {
    private val contextRunner = ApplicationContextRunner()
        .withUserConfiguration(MysqlConfiguration::class.java)
        .withPropertyValues("app.consumer.enabled=true")

    @Test
    fun `enabled consumer requires mysql url username and password`() {
        listOf(
            arrayOf("app.mysql.username=test", "app.mysql.password=test") to "app.mysql.url",
            arrayOf("app.mysql.url=r2dbc:mysql://localhost/messages", "app.mysql.password=test") to "app.mysql.username",
            arrayOf("app.mysql.url=r2dbc:mysql://localhost/messages", "app.mysql.username=test") to "app.mysql.password",
        ).forEach { (properties, missingName) ->
            contextRunner.withPropertyValues(*properties).run { context ->
                assertThat(context).hasFailed()
                assertThat(context.startupFailure).hasRootCauseMessage("$missingName is required when app.consumer.enabled=true")
            }
        }
    }

    @Test
    fun `enabled consumer starts with a pure r2dbc configuration without jdbc migration`() {
        contextRunner
            .withBean(ObjectMapper::class.java, { ObjectMapper() })
            .withPropertyValues(
                "app.mysql.url=r2dbc:mysql://localhost/messages",
                "app.mysql.username=test",
                "app.mysql.password=test",
            )
            .run { context ->
                assertThat(context).hasNotFailed()
                assertThat(context).hasSingleBean(ConnectionFactory::class.java)
                assertThat(context).hasSingleBean(TransactionalOperator::class.java)
            }
    }
}
