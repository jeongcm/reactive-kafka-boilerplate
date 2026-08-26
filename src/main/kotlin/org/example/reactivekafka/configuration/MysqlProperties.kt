package org.example.reactivekafka.configuration

import org.springframework.boot.context.properties.ConfigurationProperties

/** 소비 메시지 저장 어댑터가 사용할 R2DBC MySQL 연결 정보를 바인딩하는 설정 값이다. */
@ConfigurationProperties("app.mysql")
data class MysqlProperties(
    val url: String = "",
    val username: String = "",
    val password: String = "",
) {
    /** 소비 기능을 시작하기 전에 필수 값과 R2DBC MySQL URL 형식을 검증한다. */
    fun requireConfigured() {
        require(url.isNotBlank()) { "app.mysql.url is required when app.consumer.enabled=true" }
        require(username.isNotBlank()) { "app.mysql.username is required when app.consumer.enabled=true" }
        require(password.isNotBlank()) { "app.mysql.password is required when app.consumer.enabled=true" }
        require(url.startsWith(R2DBC_MYSQL_PREFIX)) {
            "app.mysql.url must start with $R2DBC_MYSQL_PREFIX"
        }
    }

    /** 허용하는 R2DBC MySQL URL 형식을 나타내는 내부 상수다. */
    private companion object {
        const val R2DBC_MYSQL_PREFIX = "r2dbc:mysql://"
    }
}
