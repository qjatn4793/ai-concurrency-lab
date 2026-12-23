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

    private val transaction = TransactionTemplate(transactionManager)

    fun handle(event: OrderEvent) {
        // Once the row exists, "0 rows updated" below can only mean a duplicate or late event.
        ensureProjectionExists(event.orderId)

        transaction.executeWithoutResult {
            val applied = projectedOrderRepository.applyIfNewer(
                orderId = event.orderId,
                newStatus = event.type,
                newSequence = event.sequence,
                updatedAt = System.currentTimeMillis(),
            )
            // The side effect commits or rolls back together with the sequence change.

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

    private fun ensureProjectionExists(orderId: String) {
        if (projectedOrderRepository.existsById(orderId)) return
        try {
            projectedOrderRepository.insertCreated(orderId, System.currentTimeMillis())

        } catch (e: DataIntegrityViolationException) {
            // Fine if a concurrent consumer created the row first; anything else is a real error.
            if (!projectedOrderRepository.existsById(orderId)) throw e
        }
    }
}
