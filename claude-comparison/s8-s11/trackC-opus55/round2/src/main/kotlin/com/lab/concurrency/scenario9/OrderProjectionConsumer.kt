package com.lab.concurrency.scenario9

import org.springframework.dao.DataAccessException
import org.springframework.dao.DataIntegrityViolationException
import org.springframework.dao.TransientDataAccessException
import org.springframework.stereotype.Service
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.transaction.support.TransactionTemplate
import java.util.concurrent.ThreadLocalRandom

/**
 * Scenario 9 — consumes order events and updates the order projection plus its side effects.
 * Delivery is at-least-once and events can arrive out of order.
 *
 * One transaction per event: create-if-absent + SELECT ... FOR UPDATE on the projection row, so
 * all handlers of one order serialize. Events with sequence <= lastSequence are ignored entirely
 * (latest-state-wins; superseded events produce no side effect). eventId is unique as a backstop.
 * Races on first creation / duplicate inserts / lock timeouts roll back and retry the whole event.
 */
@Service
class OrderProjectionConsumer(
    private val projectedOrderRepository: ProjectedOrderRepository,
    private val orderSideEffectRepository: OrderSideEffectRepository,
    transactionManager: PlatformTransactionManager,
) {

    private val transactionTemplate = TransactionTemplate(transactionManager)

    fun handle(event: OrderEvent) {
        var attempt = 1
        while (true) {
            try {
                transactionTemplate.executeWithoutResult { apply(event) }
                return
            } catch (e: DataAccessException) {
                val retryable = e is DataIntegrityViolationException || e is TransientDataAccessException
                if (!retryable || attempt >= MAX_ATTEMPTS) throw e
                Thread.sleep(BACKOFF_MILLIS * attempt + ThreadLocalRandom.current().nextLong(BACKOFF_MILLIS))
                attempt++
            }
        }
    }

    private fun apply(event: OrderEvent) {
        val order = projectedOrderRepository.findByIdForUpdate(event.orderId).orElse(null)
            ?: run {
                // Concurrent creator => duplicate key => whole transaction retried, then the lock path wins.
                projectedOrderRepository.insertInitial(event.orderId, "CREATED", 0L, System.currentTimeMillis())
                projectedOrderRepository.findByIdForUpdate(event.orderId)
                    .orElseThrow { IllegalStateException("Projection for ${event.orderId} vanished after insert") }
            }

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

    companion object {
        private const val MAX_ATTEMPTS = 5
        private const val BACKOFF_MILLIS = 10L
    }
}
