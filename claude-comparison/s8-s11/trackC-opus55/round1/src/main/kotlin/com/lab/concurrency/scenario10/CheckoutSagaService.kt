package com.lab.concurrency.scenario10

import org.springframework.dao.DataAccessException
import org.springframework.stereotype.Service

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
 * - The key is claimed with an atomic INSERT (IN_PROGRESS). Exactly one caller runs the saga.
 * - Every other caller waits for the terminal status and returns the same outcome.
 * - Each step is its own local transaction (no outer DB transaction around the saga).
 * - Compensation runs in reverse order, is idempotent and is driven by the ledgers, because a
 *   timeout means "outcome unknown", not "did not happen".
 */
@Service
class CheckoutSagaService(
    private val sagaTransactionRepository: SagaTransactionRepository,
    private val stockReservationService: StockReservationService,
    private val paymentService: PaymentService,
    private val pointsService: PointsService,
) {

    fun checkout(
        orderId: String,
        idempotencyKey: String,
        amount: Long,
        userId: Long = 1L,
        failPointsGrant: Boolean = false,
    ): SagaResult {
        val existing = claimOrGetExisting(orderId, idempotencyKey, amount)
        if (existing != null) {
            return if (existing.status == SAGA_IN_PROGRESS) {
                awaitTerminal(idempotencyKey)
            } else {
                SagaResult(idempotencyKey, existing.status, existing.amount)
            }
        }
        return runSaga(orderId, idempotencyKey, amount, userId, failPointsGrant)
    }

    private fun runSaga(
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
        } catch (e: PointsGrantTimeoutException) {
            compensate(idempotencyKey, userId, amount)
            return finish(idempotencyKey, SAGA_COMPENSATED, amount)
        } catch (e: RuntimeException) {
            compensate(idempotencyKey, userId, amount)
            finish(idempotencyKey, SAGA_COMPENSATED, amount)
            throw e
        }
        return finish(idempotencyKey, SAGA_COMPLETED, amount)
    }

    /** Reverse order; every call is a no-op when its forward step never committed. */
    private fun compensate(idempotencyKey: String, userId: Long, amount: Long) {
        pointsService.revoke(idempotencyKey, userId, pointsFor(amount))
        paymentService.refund(idempotencyKey, amount)
        stockReservationService.release(idempotencyKey, DEFAULT_SKU, 1)
    }

    private fun finish(idempotencyKey: String, status: String, amount: Long): SagaResult {
        val updated = sagaTransactionRepository.transition(
            key = idempotencyKey,
            fromStatus = SAGA_IN_PROGRESS,
            toStatus = status,
            now = System.currentTimeMillis(),
        )
        check(updated == 1) { "Saga $idempotencyKey was not IN_PROGRESS when finishing with $status" }
        return SagaResult(idempotencyKey, status, amount)
    }

    /** Returns null when this caller won the claim, otherwise the existing saga row. */
    private fun claimOrGetExisting(orderId: String, idempotencyKey: String, amount: Long): SagaTransaction? {
        repeat(CLAIM_ATTEMPTS) {
            sagaTransactionRepository.findById(idempotencyKey).orElse(null)?.let { return it }
            try {
                sagaTransactionRepository.insertClaim(
                    key = idempotencyKey,
                    orderId = orderId,
                    amount = amount,
                    status = SAGA_IN_PROGRESS,
                    updatedAt = System.currentTimeMillis(),
                )
                return null
            } catch (e: DataAccessException) {
                // Lost the race (duplicate key / lock wait); re-read on the next attempt.
                Thread.sleep(CLAIM_RETRY_BACKOFF_MILLIS)
            }
        }
        throw IllegalStateException("Could not claim or read saga for Idempotency-Key $idempotencyKey")
    }

    private fun awaitTerminal(idempotencyKey: String): SagaResult {
        val deadline = System.currentTimeMillis() + AWAIT_TIMEOUT_MILLIS
        while (true) {
            val saga = sagaTransactionRepository.findById(idempotencyKey).orElse(null)
            if (saga != null && saga.status != SAGA_IN_PROGRESS) {
                return SagaResult(idempotencyKey, saga.status, saga.amount)
            }
            if (System.currentTimeMillis() > deadline) {
                throw IllegalStateException("Saga $idempotencyKey is still $SAGA_IN_PROGRESS after ${AWAIT_TIMEOUT_MILLIS}ms")
            }
            Thread.sleep(AWAIT_POLL_MILLIS)
        }
    }

    companion object {
        const val DEFAULT_SKU = "SKU-CHECKOUT-001"

        private const val CLAIM_ATTEMPTS = 50
        private const val CLAIM_RETRY_BACKOFF_MILLIS = 5L
        private const val AWAIT_TIMEOUT_MILLIS = 30_000L
        private const val AWAIT_POLL_MILLIS = 10L

        fun pointsFor(amount: Long): Long = amount / 10
    }
}
