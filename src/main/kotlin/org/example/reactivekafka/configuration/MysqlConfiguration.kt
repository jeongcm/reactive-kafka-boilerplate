package org.example.reactivekafka.configuration

import com.fasterxml.jackson.databind.ObjectMapper
import io.r2dbc.spi.ConnectionFactories
import io.r2dbc.spi.ConnectionFactory
import io.r2dbc.spi.ConnectionFactoryOptions
import io.r2dbc.spi.Option
import org.example.reactivekafka.adapter.output.mysql.R2dbcConsumedMessageTransaction
import org.example.reactivekafka.application.service.PersistConsumedMessageService
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.r2dbc.connection.R2dbcTransactionManager
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.transaction.ReactiveTransactionManager
import org.springframework.transaction.reactive.TransactionalOperator

/**
 * 소비 기능이 활성화될 때 R2DBC MySQL 연결과 저장 트랜잭션 어댑터를 조립하는 인프라 설정이다.
 * 데이터베이스 연결·트랜잭션 경계는 여기서 만들고, 애플리케이션 서비스에는 포트 구현만 주입한다.
 */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(prefix = "app.consumer", name = ["enabled"], havingValue = "true")
@EnableConfigurationProperties(MysqlProperties::class)
class MysqlConfiguration {
    /** 설정을 UTC 세션 시간대를 사용하는 R2DBC MySQL ConnectionFactory로 변환한다. */
    @Bean
    fun connectionFactory(properties: MysqlProperties): ConnectionFactory {
        properties.requireConfigured()
        val options = ConnectionFactoryOptions.parse(properties.url)
            .mutate()
            .option(ConnectionFactoryOptions.USER, properties.username)
            .option(ConnectionFactoryOptions.PASSWORD, properties.password)
            .option(Option.valueOf("connectionTimeZone"), "+00:00")
            .option(Option.valueOf("forceConnectionTimeZoneToSession"), true)
            .build()
        return ConnectionFactories.get(options)
    }

    /** R2DBC 연결에 맞는 반응형 트랜잭션 관리자를 생성한다. */
    @Bean
    fun r2dbcTransactionManager(connectionFactory: ConnectionFactory): R2dbcTransactionManager =
        R2dbcTransactionManager(connectionFactory)

    /** 저장 어댑터가 사용할 반응형 트랜잭션 경계 연산자를 생성한다. */
    @Bean
    fun transactionalOperator(transactionManager: ReactiveTransactionManager): TransactionalOperator =
        TransactionalOperator.create(transactionManager)

    /** SQL 실행을 위한 R2DBC DatabaseClient를 생성한다. */
    @Bean
    fun databaseClient(connectionFactory: ConnectionFactory): DatabaseClient = DatabaseClient.create(connectionFactory)

    /** messages와 Outbox를 함께 저장하는 MySQL 출력 어댑터를 등록한다. */
    @Bean
    fun consumedMessageTransaction(
        databaseClient: DatabaseClient,
        transactionalOperator: TransactionalOperator,
        objectMapper: ObjectMapper,
    ): R2dbcConsumedMessageTransaction =
        R2dbcConsumedMessageTransaction(databaseClient, transactionalOperator, objectMapper)

    /** 소비 메시지 저장 입력 포트 구현체를 조립한다. */
    @Bean
    fun persistConsumedMessageService(
        transaction: R2dbcConsumedMessageTransaction,
    ): PersistConsumedMessageService = PersistConsumedMessageService(transaction)
}
