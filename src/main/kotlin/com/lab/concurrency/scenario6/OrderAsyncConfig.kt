package com.lab.concurrency.scenario6

import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.scheduling.annotation.EnableAsync
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor

/**
 * Async executor configuration for Scenario 6 order events.
 */
@Configuration
@EnableAsync
class OrderAsyncConfig {

    @Bean(name = ["orderEventExecutor"])
    fun orderEventExecutor(): ThreadPoolTaskExecutor =
        ThreadPoolTaskExecutor().apply {
            corePoolSize = 64
            maxPoolSize = 64
            queueCapacity = 500
            setThreadNamePrefix("order-event-")
            initialize()
        }
}
