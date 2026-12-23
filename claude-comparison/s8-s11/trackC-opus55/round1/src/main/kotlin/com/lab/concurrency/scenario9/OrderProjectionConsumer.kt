package com.lab.concurrency.scenario9

import org.springframework.dao.DataAccessException
import org.springframework.stereotype.Service
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.transaction.support.TransactionTemplate

/**
 * Scenario 9 — consumes order events and updates the order projection plus its side effects.
 * Delivery is at-least-once and events can arrive out of order.
 *
 * - The projection row is locked (SELECT ... FOR UPDATE) so handlers for the same order serialize.
 * - Events with sequence <= lastSequence are late/duplicate and ignored entirely (no side effect).
 * - Side effects are keyed by a unique eventId as a second line of defence.
 */
@Service
class OrderProjectionConsumer(
    private val projectedOrderRepository: ProjectedOrderRepository,
    private val orderSideEffectRepository: OrderSideEffectRepository,
    transactionManager: PlatformTransactionManager,
) {

    private val transactionTemplate = TransactionTemplate(transactionManager)

    fun handle(event: OrderEvent) {
        ensureProjectionExists(event.orderId)
        transactionTemplate.executeWithoutResult { apply(event) }
    }

    private fun ensureProjectionExists(orderId: String) {
        if (projectedOrderRepository.existsById(orderId)) return
        try {
            projectedOrderRepository.insertInitial(orderId, "CREATED", 0L, System.currentTimeMillis())
        } catch (e: DataAccessException) {
            // A concurrent consumer created it first; anything else is a real error.
            if (!projectedOrderRepository.existsById(orderId)) throw e
        }
    }

    private fun apply(event: OrderEvent) {
        val order = projectedOrderRepository.findByIdForUpdate(event.orderId)
            .orElseThrow { IllegalStateException("Projection missing for order ${event.orderId}") }

        // Late, re-delivered or out-of-order event: never regress state, never re-run side effects.
        if (event.sequence <= order.lastSequence) return
        if (orderSideEffectRepository.existsByEventId(event.eventId)) return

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
