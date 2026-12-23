package com.lab.concurrency.scenario10

import org.springframework.dao.DataIntegrityViolationException
import org.springframework.stereotype.Service
import org.springframework.transaction.support.TransactionSynchronizationManager
import java.util.concurrent.TimeUnit

data class SagaResult(
    val idempotencyKey: String,
    val status: String,
    val amount: Long,
)

const val SAGA_IN_PROGRESS = "IN_PROGRESS"
const val SAGA_COMPENSATING = "COMPENSATING"
const val SAGA_COMPLETED = "COMPLETED"

const val SAGA_COMPENSATED = "COMPENSATED"

/** The saga behind this Idempotency-Key has not settled yet. Retry later with the same key. */
class SagaInProgressException(message: String) : RuntimeException(message)

/**
 * Scenario 10 — checkout saga: Reserve Stock -> Charge Payment -> Grant Points.
 *
 * Callers retry with the same Idempotency-Key when they do not receive a response; up to ten
 * retries with the same key can arrive at the same moment.
 *
 * The saga row is the single source of truth. The caller that inserts it runs the saga; everyone
 * else waits for its final status:
 *
 *     IN_PROGRESS -> COMPLETED
 *     IN_PROGRESS -> COMPENSATING -> COMPENSATED

 */
@Service
class CheckoutSagaService(
    private val sagaTransactionRepository: SagaTransactionRepository,
    private val stockReservationService: StockReservationService,
    private val paymentService: PaymentService,
    private val pointsService: PointsService,
) {

    /**
     * Not transactional on purpose: each step commits on its own, so concurrent retries can see the
     * saga status, and a failure is undone by compensation instead of a rollback.
     */
    fun checkout(
        orderId: String,
        idempotencyKey: String,

        amount: Long,
        userId: Long = 1L,
        failPointsGrant: Boolean = false,
    ): SagaResult {
        check(!TransactionSynchronizationManager.isActualTransactionActive()) {
            "checkout() must not run inside a caller's transaction: every saga step has to commit on its own"
        }

        if (claim(idempotencyKey, orderId, amount)) {
            runSaga(orderId, idempotencyKey, amount, userId, failPointsGrant)
        }
        return awaitOutcome(idempotencyKey)
    }

    /** Returns true for exactly one caller per Idempotency-Key. */
    private fun claim(idempotencyKey: String, orderId: String, amount: Long): Boolean {

        if (sagaTransactionRepository.existsById(idempotencyKey)) return false
        return try {
            sagaTransactionRepository.insertInProgress(
                idempotencyKey,
                orderId,
                amount,
                System.currentTimeMillis(),
            )
            true
        } catch (e: DataIntegrityViolationException) {
            // Another retry inserted the key first. Without a row it was some other constraint problem.
            if (!sagaTransactionRepository.existsById(idempotencyKey)) throw e
            false
        }
    }


    private fun runSaga(
        orderId: String,
        idempotencyKey: String,
        amount: Long,
        userId: Long,
        failPointsGrant: Boolean,
    ) {
        try {
            stockReservationService.reserve(idempotencyKey, DEFAULT_SKU, 1)
            paymentService.charge(idempotencyKey, orderId, amount)
            pointsService.grant(idempotencyKey, userId, pointsFor(amount), failPointsGrant)
            moveStatus(idempotencyKey, SAGA_IN_PROGRESS, SAGA_COMPLETED)
        } catch (e: PointsGrantTimeoutException) {
            // Unknown outcome, not a failed one: the grant may already be committed. Each compensation
            // consults its own ledger and undoes only what was really applied.
            compensate(idempotencyKey, amount, userId)

        } catch (e: Exception) {
            compensate(idempotencyKey, amount, userId)
            throw e
        }
    }

    private fun compensate(idempotencyKey: String, amount: Long, userId: Long) {
        // Only one transition can leave IN_PROGRESS, so a completed saga is never compensated and
        // compensation never starts twice.
        if (!moveStatus(idempotencyKey, SAGA_IN_PROGRESS, SAGA_COMPENSATING)) return

        pointsService.revoke(idempotencyKey, userId, pointsFor(amount))
        paymentService.refund(idempotencyKey, amount)
        stockReservationService.release(idempotencyKey, DEFAULT_SKU, 1)

        moveStatus(idempotencyKey, SAGA_COMPENSATING, SAGA_COMPENSATED)

    }

    private fun moveStatus(idempotencyKey: String, expected: String, next: String): Boolean =
        sagaTransactionRepository.transition(idempotencyKey, expected, next, System.currentTimeMillis()) == 1

    /** Polls without holding a connection or a row lock between reads. */
    private fun awaitOutcome(idempotencyKey: String): SagaResult {
        val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(OUTCOME_WAIT_MILLIS)
        while (true) {
            val saga = sagaTransactionRepository.findById(idempotencyKey)
                .orElseThrow { IllegalStateException("Saga not found: $idempotencyKey") }
            if (saga.status == SAGA_COMPLETED || saga.status == SAGA_COMPENSATED) {
                return SagaResult(idempotencyKey, saga.status, saga.amount)
            }
            if (System.nanoTime() - deadline >= 0) {
                throw SagaInProgressException("Saga $idempotencyKey is still ${saga.status}")

            }
            Thread.sleep(OUTCOME_POLL_MILLIS)
        }
    }

    companion object {
        const val DEFAULT_SKU = "SKU-CHECKOUT-001"

        private const val OUTCOME_WAIT_MILLIS = 10_000L
        private const val OUTCOME_POLL_MILLIS = 20L

        fun pointsFor(amount: Long): Long = amount / 10
    }
}
