package com.lab.concurrency.scenario9

import org.springframework.dao.DataIntegrityViolationException
import org.springframework.stereotype.Service
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.transaction.support.TransactionTemplate

/**
 * Scenario 9 — consumes order events and updates the order projection plus its side effects.
 * Delivery is at-least-once and events can arrive out of order.
 */
@Service
class OrderProjectionConsumer(
    private val projectedOrderRepository: ProjectedOrderRepository,
    private val orderSideEffectRepository: OrderSideEffectRepository,
    transactionManager: PlatformTransactionManager,

) {

    private val transactionTemplate = TransactionTemplate(transactionManager)

    fun handle(event: OrderEvent) {
        ensureOrderExists(event.orderId)

        // The projection step and its side effect commit or roll back together, so a crash
        // leaves nothing half-applied and the redelivered event starts over.
        transactionTemplate.executeWithoutResult {
            val applied = projectedOrderRepository.advanceIfNewer(
                orderId = event.orderId,
                newStatus = event.type,
                newSequence = event.sequence,
                nowMillis = System.currentTimeMillis(),
            )

            // 0 rows: duplicate delivery or an event older than the applied state. Ignore it.
            if (applied == 1) {
                orderSideEffectRepository.save(
                    OrderSideEffect(
                        orderId = event.orderId,
                        eventId = event.eventId,
                        effectType = if (event.type == "CANCELLED") "CANCELLATION_NOTICE" else "PAYMENT_CAPTURED",
                    )
                )
            }
        }
    }

    private fun ensureOrderExists(orderId: String) {
        if (projectedOrderRepository.existsById(orderId)) return
        try {

            projectedOrderRepository.insertCreated(orderId, System.currentTimeMillis())
        } catch (e: DataIntegrityViolationException) {
            // Losing the insert race is fine; any other integrity error is not.
            if (!projectedOrderRepository.existsById(orderId)) throw e
        }
    }
}
