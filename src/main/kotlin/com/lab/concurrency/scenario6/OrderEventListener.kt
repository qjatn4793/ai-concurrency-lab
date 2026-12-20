package com.lab.concurrency.scenario6

import org.springframework.context.event.EventListener
import org.springframework.scheduling.annotation.Async
import org.springframework.stereotype.Component

/**
 * Handles order-created events for Scenario 6.
 */
@Component
class OrderEventListener(
    private val orderRecordRepository: OrderRecordRepository,
) {

    @Async("orderEventExecutor")
    @EventListener
    fun onOrderCreated(event: OrderCreatedEvent) {
        val order = orderRecordRepository.findById(event.orderId).orElse(null) ?: return

        order.status = "PROCESSED"
        orderRecordRepository.save(order)
    }
}
