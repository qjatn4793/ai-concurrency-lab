package com.lab.concurrency.scenario9

import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional

/**
 * Scenario 9 — consumes order events and updates the order projection plus its side effects.
 * Delivery is at-least-once and events can arrive out of order.
 */
@Service
class OrderProjectionConsumer(
    private val projectedOrderRepository: ProjectedOrderRepository,
    private val orderSideEffectRepository: OrderSideEffectRepository,
) {

    @Transactional
    fun handle(event: OrderEvent) {
        val order = projectedOrderRepository.findById(event.orderId).orElseGet {
            projectedOrderRepository.save(
                ProjectedOrder(
                    orderId = event.orderId,
                    status = "CREATED",
                    lastSequence = 0,
                    updatedAt = System.currentTimeMillis(),
                )
            )
        }

        order.status = event.type
        order.lastSequence = event.sequence
        order.updatedAt = System.currentTimeMillis()
        projectedOrderRepository.save(order)

        orderSideEffectRepository.save(
            OrderSideEffect(
                orderId = event.orderId,
                eventId = event.eventId,
                effectType = if (event.type == "CANCELLED") "CANCELLATION_NOTICE" else "PAYMENT_CAPTURED",
            )
        )
    }
}
