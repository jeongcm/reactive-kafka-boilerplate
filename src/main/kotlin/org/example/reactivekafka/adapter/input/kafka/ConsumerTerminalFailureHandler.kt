package org.example.reactivekafka.adapter.input.kafka

import org.slf4j.LoggerFactory
import org.springframework.context.ConfigurableApplicationContext
import reactor.core.scheduler.Scheduler
import reactor.core.scheduler.Schedulers

/** 재시도할 수 없는 소비 오류를 애플리케이션 생명주기 경계에 전달한다. */
fun interface ConsumerTerminalFailureHandler {
    /** 정상 서비스처럼 남지 않도록 terminal 소비 오류를 처리한다. */
    fun handle(failure: Throwable)
}

/** terminal 소비 오류가 발생하면 별도 실행 경계에서 Spring 컨텍스트를 종료한다. */
class SpringContextConsumerTerminalFailureHandler(
    private val context: ConfigurableApplicationContext,
    private val scheduler: Scheduler = Schedulers.boundedElastic(),
) : ConsumerTerminalFailureHandler {
    private val logger = LoggerFactory.getLogger(javaClass)

    /** Kafka sender thread와 Spring destroy 경계를 분리한 뒤 컨텍스트를 닫는다. */
    override fun handle(failure: Throwable) {
        scheduler.schedule {
            logger.error(
                "Closing application context after terminal Kafka consumer failure: failureType={}",
                failure.javaClass.name,
            )
            context.close()
        }
    }
}
