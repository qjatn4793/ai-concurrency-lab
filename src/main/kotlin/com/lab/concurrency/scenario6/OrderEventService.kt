package com.lab.concurrency.scenario6

import org.springframework.context.ApplicationEventPublisher
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional

/**
 * Scenario 6 — order creation with an asynchronous processing event.
 */
@Service
class OrderEventService(
    private val orderRecordRepository: OrderRecordRepository,
    private val applicationEventPublisher: ApplicationEventPublisher,
) {

    @Transactional
    fun createOrder(productName: String): Long {
        val order = orderRecordRepository.save(
            OrderRecord(productName = productName, status = "CREATED")
        )

        applicationEventPublisher.publishEvent(OrderCreatedEvent(order.id!!))

        // Simulates the post-order bookkeeping that runs before the transaction commits.
        Thread.sleep(5)

        return order.id!!
    }
}
