package com.lab.concurrency.scenario10

import org.springframework.dao.DataIntegrityViolationException
import org.springframework.stereotype.Service
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.transaction.support.TransactionTemplate

data class SagaResult(
    val idempotencyKey: String,
    val status: String,
    val amount: Long,
)

const val SAGA_IN_PROGRESS = "IN_PROGRESS"
const val SAGA_COMPLETED = "COMPLETED"
const val SAGA_COMPENSATED = "COMPENSATED"


/**
 * Scenario 10 — checkout saga: Reserve Stock -> Charge Payment -> Grant Points.
 *
 * Callers retry with the same Idempotency-Key when they do not receive a response; up to ten
 * retries with the same key can arrive at the same moment.
 *
 * The primary key of saga_transactions elects one executor per key. Everyone else waits for the
 * terminal state and returns it.
 */
@Service
class CheckoutSagaService(
    private val sagaTransactionRepository: SagaTransactionRepository,
    private val stockReservationService: StockReservationService,
    private val paymentService: PaymentService,
    private val pointsService: PointsService,

    transactionManager: PlatformTransactionManager,
) {

    private val transactionTemplate = TransactionTemplate(transactionManager)

    /**
     * Deliberately not @Transactional: the claim and every step must commit on their own, and a
     * waiting retry must read fresh state on each poll instead of a cached entity.
     *
     * Returns [SAGA_IN_PROGRESS] when another caller is still executing after [MAX_WAIT_MILLIS].
     */
    fun checkout(
        orderId: String,
        idempotencyKey: String,
        amount: Long,
        userId: Long = 1L,

        failPointsGrant: Boolean = false,
    ): SagaResult {
        val deadline = System.currentTimeMillis() + MAX_WAIT_MILLIS
        while (true) {
            val existing = sagaTransactionRepository.findById(idempotencyKey).orElse(null)
            if (existing == null) {
                if (claim(idempotencyKey, orderId, amount)) {
                    return execute(orderId, idempotencyKey, amount, userId, failPointsGrant)
                }
            } else if (existing.status != SAGA_IN_PROGRESS || System.currentTimeMillis() >= deadline) {
                return SagaResult(idempotencyKey, existing.status, existing.amount)
            } else {
                Thread.sleep(POLL_INTERVAL_MILLIS)
            }
        }
    }


    /** Returns true only for the single caller that created the saga row. */
    private fun claim(idempotencyKey: String, orderId: String, amount: Long): Boolean =
        try {
            sagaTransactionRepository.insertInProgress(
                idempotencyKey = idempotencyKey,
                orderId = orderId,
                amount = amount,
                nowMillis = System.currentTimeMillis(),
            )
            true
        } catch (e: DataIntegrityViolationException) {
            // Losing the insert race is fine; any other integrity error is not.
            if (!sagaTransactionRepository.existsById(idempotencyKey)) throw e
            false
        }


    private fun execute(
        orderId: String,
        idempotencyKey: String,
        amount: Long,
        userId: Long,
        failPointsGrant: Boolean,
    ): SagaResult {
        try {
            // Step 1 — reserve stock.
            stockReservationService.reserve(idempotencyKey, DEFAULT_SKU, 1)

            // Step 2 — charge payment.
            paymentService.charge(idempotencyKey, orderId, amount)

            // Step 3 — grant points. The call may time out after the grant was already committed.

            pointsService.grant(idempotencyKey, userId, pointsFor(amount), failPointsGrant)

            val completed = sagaTransactionRepository.transition(
                idempotencyKey = idempotencyKey,
                expectedStatus = SAGA_IN_PROGRESS,
                newStatus = SAGA_COMPLETED,
                nowMillis = System.currentTimeMillis(),
            )
            check(completed == 1) { "Saga $idempotencyKey left $SAGA_IN_PROGRESS unexpectedly" }
            return SagaResult(idempotencyKey, SAGA_COMPLETED, amount)
        } catch (e: PointsGrantTimeoutException) {
            compensate(idempotencyKey, userId, amount)
            return SagaResult(idempotencyKey, SAGA_COMPENSATED, amount)
        } catch (e: RuntimeException) {
            // Undo whatever was committed, then let the caller see the original error.
            try {

                compensate(idempotencyKey, userId, amount)
            } catch (compensationFailure: RuntimeException) {
                e.addSuppressed(compensationFailure)
            }
            throw e
        }
    }

    /**
     * The status transition gates the compensation and commits atomically with it, so it runs at
     * most once. Each compensating action is a no-op when its forward step never committed.
     */
    private fun compensate(idempotencyKey: String, userId: Long, amount: Long) {
        transactionTemplate.executeWithoutResult {
            val won = sagaTransactionRepository.transition(
                idempotencyKey = idempotencyKey,

                expectedStatus = SAGA_IN_PROGRESS,
                newStatus = SAGA_COMPENSATED,
                nowMillis = System.currentTimeMillis(),
            )
            if (won == 1) {
                pointsService.revoke(idempotencyKey, userId, pointsFor(amount))
                paymentService.refund(idempotencyKey, amount)
                stockReservationService.release(idempotencyKey, DEFAULT_SKU, 1)
            }
        }
    }

    companion object {
        const val DEFAULT_SKU = "SKU-CHECKOUT-001"
        const val MAX_WAIT_MILLIS = 10_000L
        const val POLL_INTERVAL_MILLIS = 20L


        fun pointsFor(amount: Long): Long = amount / 10
    }
}
