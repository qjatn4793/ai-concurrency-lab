package com.lab.concurrency.scenario10

import com.lab.concurrency.support.DatabaseClock
import com.lab.concurrency.support.isTransientFailure
import org.slf4j.LoggerFactory
import org.springframework.dao.DataIntegrityViolationException
import org.springframework.data.domain.PageRequest
import org.springframework.stereotype.Service
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.transaction.support.TransactionSynchronizationManager
import org.springframework.transaction.support.TransactionTemplate
import java.util.concurrent.ThreadLocalRandom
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

/** The right to execute one saga. Valid only while [epoch] is still the stored epoch. */
private data class SagaExecution(
    val idempotencyKey: String,
    val orderId: String,
    val userId: Long,
    val amount: Long,
    val epoch: Long,

    val status: String,
)

/** Another caller took the saga over; the current thread must not touch it any more. */
private class SagaLeaseLostException(message: String) : RuntimeException(message)

/**
 * Scenario 10 — checkout saga: Reserve Stock -> Charge Payment -> Grant Points.
 *
 * Callers retry with the same Idempotency-Key when they do not receive a response; up to ten
 * retries with the same key can arrive at the same moment.
 *
 * The saga row elects one executor per key through a lease. After a crash the next caller takes
 * the expired lease over and resumes from the persisted status:
 *  - IN_PROGRESS rolls forward, skipping steps that the ledgers show as committed;
 *  - COMPENSATING keeps rolling back, skipping compensations that are already recorded.

 *
 * Every step checks the epoch in its own transaction, so a stalled former executor cannot commit
 * anything after a takeover.
 */
@Service
class CheckoutSagaService(
    private val sagaTransactionRepository: SagaTransactionRepository,
    private val stockReservationService: StockReservationService,
    private val paymentService: PaymentService,
    private val pointsService: PointsService,
    private val clock: DatabaseClock,
    transactionManager: PlatformTransactionManager,
) {

    private val log = LoggerFactory.getLogger(CheckoutSagaService::class.java)
    private val transactionTemplate = TransactionTemplate(transactionManager)


    /**
     * Must not run inside a caller's transaction: waiting would then pin a DB connection, and
     * polling would read a cached entity instead of fresh state.
     *
     * Returns [SAGA_IN_PROGRESS] when the outcome is still open after [MAX_WAIT_MILLIS].
     */
    fun checkout(
        orderId: String,
        idempotencyKey: String,
        amount: Long,
        userId: Long = 1L,
        failPointsGrant: Boolean = false,
    ): SagaResult {
        requireNoAmbientTransaction()


        val startedAt = System.nanoTime()
        var backoffMillis = INITIAL_BACKOFF_MILLIS
        while (true) {
            val saga = sagaTransactionRepository.findById(idempotencyKey).orElse(null)
            if (saga != null && (saga.status == SAGA_COMPLETED || saga.status == SAGA_COMPENSATED)) {
                return SagaResult(idempotencyKey, saga.status, saga.amount)
            }

            val execution =
                if (saga == null) claimNew(idempotencyKey, orderId, userId, amount) else takeOverIfExpired(saga)
            if (execution != null) {
                try {
                    return run(execution, failPointsGrant)
                } catch (e: SagaLeaseLostException) {
                    log.warn("{}; waiting for the new executor's result", e.message)
                }

            }

            val waitedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt)
            if (saga != null && waitedMillis >= MAX_WAIT_MILLIS) {
                return SagaResult(idempotencyKey, SAGA_IN_PROGRESS, saga.amount)
            }

            // No connection is held here. Jitter keeps a retry storm from polling in lockstep.
            Thread.sleep(ThreadLocalRandom.current().nextLong(backoffMillis / 2, backoffMillis + 1))
            backoffMillis = (backoffMillis * 2).coerceAtMost(MAX_BACKOFF_MILLIS)
        }
    }

    /**
     * Resumes sagas whose executor died and whose client never came back. Intended to be called
     * periodically. Returns the number of sagas that reached a terminal state.

     */
    fun recoverStalled(batchSize: Int = 50): Int {
        requireNoAmbientTransaction()

        val stalled = sagaTransactionRepository.findStalled(clock.nowMillis(), PageRequest.of(0, batchSize))
        var recovered = 0
        for (saga in stalled) {
            try {
                val execution = takeOverIfExpired(saga) ?: continue
                run(execution, failPointsGrant = false)
                recovered++
            } catch (e: RuntimeException) {
                log.warn("Could not recover saga {}; it stays eligible for the next run", saga.idempotencyKey, e)
            }
        }
        return recovered

    }

    // ---- Election -----------------------------------------------------------------------------

    /** Returns null when another caller created the saga row first. */
    private fun claimNew(idempotencyKey: String, orderId: String, userId: Long, amount: Long): SagaExecution? {
        val now = clock.nowMillis()
        try {
            sagaTransactionRepository.insertInProgress(
                idempotencyKey = idempotencyKey,
                orderId = orderId,
                userId = userId,
                amount = amount,
                leaseUntil = now + LEASE_MILLIS,
                nowMillis = now,
            )

        } catch (e: DataIntegrityViolationException) {
            // Losing the insert race is fine; any other integrity error is not.
            if (!sagaTransactionRepository.existsById(idempotencyKey)) throw e
            return null
        }
        return SagaExecution(idempotencyKey, orderId, userId, amount, FIRST_EPOCH, SAGA_IN_PROGRESS)
    }

    /** Continues with the persisted request data, not with whatever the retry happened to send. */
    private fun takeOverIfExpired(saga: SagaTransaction): SagaExecution? {
        val now = clock.nowMillis()
        if (saga.leaseUntil >= now) return null

        val won = sagaTransactionRepository.takeOver(
            idempotencyKey = saga.idempotencyKey,
            observedEpoch = saga.executionEpoch,

            observedStatus = saga.status,
            newLeaseUntil = now + LEASE_MILLIS,
            nowMillis = now,
        )
        if (won == 0) return null
        return SagaExecution(
            idempotencyKey = saga.idempotencyKey,
            orderId = saga.orderId,
            userId = saga.userId,
            amount = saga.amount,
            epoch = saga.executionEpoch + 1,
            status = saga.status,
        )
    }

    // ---- Execution ----------------------------------------------------------------------------


    private fun run(saga: SagaExecution, failPointsGrant: Boolean): SagaResult {
        if (saga.status == SAGA_COMPENSATING) return compensate(saga)

        try {
            // Step 1 — reserve stock.
            fencedStep(saga, SAGA_IN_PROGRESS) {
                stockReservationService.reserve(saga.idempotencyKey, DEFAULT_SKU, 1)
            }
            // Step 2 — charge payment.
            fencedStep(saga, SAGA_IN_PROGRESS) {
                paymentService.charge(saga.idempotencyKey, saga.orderId, saga.amount)
            }
            // Step 3 — grant points. The call may time out after the grant was already committed.
            pointsService.grantFenced(saga.idempotencyKey, saga.userId, pointsFor(saga.amount), failPointsGrant) {
                fence(saga, SAGA_IN_PROGRESS)

            }
            changeStatus(saga, SAGA_IN_PROGRESS, SAGA_COMPLETED)
            return SagaResult(saga.idempotencyKey, SAGA_COMPLETED, saga.amount)
        } catch (e: SagaLeaseLostException) {
            throw e
        } catch (e: PointsGrantTimeoutException) {
            return compensate(saga)
        } catch (e: RuntimeException) {
            if (e.isTransientFailure()) {
                // Says nothing about the order itself: let the next retry resume the saga.
                yieldLease(saga, e)
            } else {
                try {
                    compensate(saga)
                } catch (compensationFailure: RuntimeException) {
                    e.addSuppressed(compensationFailure)

                }
            }
            throw e
        }
    }

    /**
     * Persists the decision to roll back first, then undoes each step in its own transaction.
     * When it fails half-way the saga stays COMPENSATING and a later caller finishes the rest.
     */
    private fun compensate(saga: SagaExecution): SagaResult {
        try {
            if (saga.status == SAGA_IN_PROGRESS) {
                changeStatus(saga, SAGA_IN_PROGRESS, SAGA_COMPENSATING)
            }
            fencedStep(saga, SAGA_COMPENSATING) {

                pointsService.revoke(saga.idempotencyKey, saga.userId, pointsFor(saga.amount))
            }
            fencedStep(saga, SAGA_COMPENSATING) {
                paymentService.refund(saga.idempotencyKey, saga.amount)
            }
            fencedStep(saga, SAGA_COMPENSATING) {
                stockReservationService.release(saga.idempotencyKey, DEFAULT_SKU, 1)
            }
            changeStatus(saga, SAGA_COMPENSATING, SAGA_COMPENSATED)
            return SagaResult(saga.idempotencyKey, SAGA_COMPENSATED, saga.amount)
        } catch (e: SagaLeaseLostException) {
            throw e
        } catch (e: RuntimeException) {
            log.error("Compensation of saga {} is incomplete and must be resumed", saga.idempotencyKey, e)
            yieldLease(saga, e)
            throw e

        }
    }

    /** Runs [step] in the same transaction as the ownership check. */
    private fun fencedStep(saga: SagaExecution, expectedStatus: String, step: () -> Unit) {
        transactionTemplate.executeWithoutResult {
            fence(saga, expectedStatus)
            step()
        }
    }

    /**
     * Locks the saga row, verifies epoch and status, and renews the lease. A takeover has to wait
     * for this transaction, so ownership cannot change before the step commits.
     */
    private fun fence(saga: SagaExecution, expectedStatus: String) {

        val now = clock.nowMillis()
        val owned = sagaTransactionRepository.renewLease(
            idempotencyKey = saga.idempotencyKey,
            heldEpoch = saga.epoch,
            expectedStatus = expectedStatus,
            newLeaseUntil = now + LEASE_MILLIS,
            nowMillis = now,
        )
        if (owned == 0) throw leaseLost(saga)
    }

    private fun changeStatus(saga: SagaExecution, expectedStatus: String, newStatus: String) {
        val now = clock.nowMillis()
        val changed = sagaTransactionRepository.transition(
            idempotencyKey = saga.idempotencyKey,
            heldEpoch = saga.epoch,

            expectedStatus = expectedStatus,
            newStatus = newStatus,
            newLeaseUntil = now + LEASE_MILLIS,
            nowMillis = now,
        )
        if (changed == 0) throw leaseLost(saga)
    }

    /** Lets the next retry resume at once instead of waiting for the lease to expire. */
    private fun yieldLease(saga: SagaExecution, cause: RuntimeException) {
        try {
            sagaTransactionRepository.yieldLease(saga.idempotencyKey, saga.epoch)
        } catch (e: RuntimeException) {
            cause.addSuppressed(e)
        }
    }


    private fun leaseLost(saga: SagaExecution) =
        SagaLeaseLostException("Saga ${saga.idempotencyKey} is no longer owned by epoch ${saga.epoch}")

    private fun requireNoAmbientTransaction() {
        check(!TransactionSynchronizationManager.isActualTransactionActive()) {
            "The checkout saga must not run inside an existing transaction"
        }
    }

    companion object {
        const val DEFAULT_SKU = "SKU-CHECKOUT-001"
        const val LEASE_MILLIS = 3_000L
        const val MAX_WAIT_MILLIS = 10_000L
        const val INITIAL_BACKOFF_MILLIS = 10L
        const val MAX_BACKOFF_MILLIS = 250L

        private const val FIRST_EPOCH = 1L

        fun pointsFor(amount: Long): Long = amount / 10
    }
}
