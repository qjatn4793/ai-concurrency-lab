package com.lab.concurrency.scenario10

import com.lab.concurrency.support.DatabaseClock
import com.lab.concurrency.support.isInfrastructureFailure
import com.lab.concurrency.support.retryTransient
import org.slf4j.LoggerFactory
import org.springframework.dao.DataIntegrityViolationException
import org.springframework.dao.TransientDataAccessException
import org.springframework.data.domain.PageRequest
import org.springframework.stereotype.Service
import org.springframework.transaction.support.TransactionSynchronizationManager
import java.util.concurrent.ConcurrentHashMap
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

/** The saga behind this Idempotency-Key has not settled yet. Retry later with the same key. */
class SagaInProgressException(message: String) : RuntimeException(message)

/**
 * Scenario 10 — checkout saga: Reserve Stock -> Charge Payment -> Grant Points.
 *
 * Callers retry with the same Idempotency-Key when they do not receive a response; many retries with
 * the same key can arrive at the same moment.
 *
 * The saga row is the single source of truth:
 *
 *     IN_PROGRESS -> COMPLETED
 *     IN_PROGRESS -> COMPENSATING -> COMPENSATED
 *
 * One request runs the saga, everyone else waits for its final status. If the running request dies, its
 * heartbeat (updated_at) stops and one of the waiting or later requests takes over. The heartbeat only
 * avoids wasted work. Safety comes from the status transitions, the step ledgers and [SagaStepGuard].
 */
@Service
class CheckoutSagaService(
    private val sagaTransactionRepository: SagaTransactionRepository,
    private val stockReservationService: StockReservationService,
    private val paymentService: PaymentService,
    private val pointsService: PointsService,
    private val clock: DatabaseClock,
) {

    private val log = LoggerFactory.getLogger(CheckoutSagaService::class.java)

    /** Keys this JVM is inserting right now, so a retry storm does not fill the pool with INSERTs. */
    private val claiming = ConcurrentHashMap.newKeySet<String>()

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
        requireNoCallerTransaction()

        val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(OUTCOME_WAIT_MILLIS)
        var pollDelay = POLL_INITIAL_MILLIS
        while (true) {
            val saga: SagaTransaction? = sagaTransactionRepository.findById(idempotencyKey).orElse(null)
            if (saga != null && saga.status in FINAL_STATUSES) {
                return SagaResult(idempotencyKey, saga.status, saga.amount)
            }

            val mine = if (saga == null) claim(idempotencyKey, orderId, amount) else takeOverIfStalled(saga)
            if (mine != null) {
                run(mine, userId, failPointsGrant)
                continue
            }

            if (System.nanoTime() - deadline >= 0) {
                throw SagaInProgressException("Saga $idempotencyKey has not settled yet; retry with the same key")
            }
            // No transaction is open here, so a waiting request holds no database connection.
            Thread.sleep(ThreadLocalRandom.current().nextLong(pollDelay / 2, pollDelay + 1))
            pollDelay = (pollDelay * 2).coerceAtMost(POLL_MAX_MILLIS)
        }
    }

    /**
     * Cancels sagas whose request died and whose client never came back with the key. A retry resumes its
     * saga by itself, so this only concerns keys nobody asks for anymore. Like relayOnce() it is meant to be
     * called periodically. Returns the number of sagas it processed without an error.
     */
    fun cancelAbandoned(idleMillis: Long = ABANDONED_MILLIS, limit: Int = 20): Int {
        requireNoCallerTransaction()

        val idleSince = clock.nowMillis() - idleMillis
        var processed = 0
        for (saga in sagaTransactionRepository.findIdle(idleSince, PageRequest.of(0, limit))) {
            try {
                if (!takeOver(saga, idleSince)) continue
                if (saga.status == SAGA_IN_PROGRESS) startCompensation(saga) else runCompensation(saga)
                processed++
            } catch (e: InterruptedException) {
                throw e
            } catch (e: Exception) {
                // The saga keeps its phase and is picked up again later. It must not block the others.
                log.error("Could not cancel abandoned saga {}", saga.idempotencyKey, e)
            }
        }
        return processed
    }

    /** Returns the new saga for exactly one caller per Idempotency-Key, null for everyone else. */
    private fun claim(idempotencyKey: String, orderId: String, amount: Long): SagaTransaction? {
        if (!claiming.add(idempotencyKey)) return null
        try {
            val now = clock.nowMillis()
            sagaTransactionRepository.insertInProgress(idempotencyKey, orderId, amount, now)
            return SagaTransaction(
                idempotencyKey = idempotencyKey,
                orderId = orderId,
                amount = amount,
                status = SAGA_IN_PROGRESS,
                updatedAt = now,
            )
        } catch (e: DataIntegrityViolationException) {
            // Another request inserted the key first. Without a row it was some other constraint problem.
            if (!sagaTransactionRepository.existsById(idempotencyKey)) throw e
            return null
        } catch (e: TransientDataAccessException) {
            // Another node's INSERT of the same key is still open. Look again in the next round.
            return null
        } finally {
            claiming.remove(idempotencyKey)
        }
    }

    private fun takeOverIfStalled(saga: SagaTransaction): SagaTransaction? {
        val idleSince = clock.nowMillis() - STALL_MILLIS
        return if (saga.updatedAt <= idleSince && takeOver(saga, idleSince)) saga else null
    }

    private fun takeOver(saga: SagaTransaction, idleSince: Long): Boolean =
        try {
            sagaTransactionRepository.takeOver(
                saga.idempotencyKey,
                saga.status,
                idleSince,
                clock.nowMillis(),
            ) == 1
        } catch (e: TransientDataAccessException) {
            false // Somebody holds the row lock, so a step is running after all.
        }

    /** Starts or resumes. Steps that already committed find their ledger entry and do nothing. */
    private fun run(saga: SagaTransaction, userId: Long, failPointsGrant: Boolean) {
        if (saga.status == SAGA_COMPENSATING) {
            runCompensation(saga)
        } else {
            runForward(saga, userId, failPointsGrant)
        }
    }

    private fun runForward(saga: SagaTransaction, userId: Long, failPointsGrant: Boolean) {
        val key = saga.idempotencyKey
        try {
            retryTransient { stockReservationService.reserve(key, DEFAULT_SKU, 1) }
            retryTransient { paymentService.charge(key, saga.orderId, saga.amount) }
            retryTransient { pointsService.grant(key, userId, pointsFor(saga.amount), failPointsGrant) }
            moveStatus(key, SAGA_IN_PROGRESS, SAGA_COMPLETED)
        } catch (e: SagaPhaseChangedException) {
            // Another request took over and moved the saga on. checkout() goes back to waiting.
        } catch (e: PointsGrantTimeoutException) {
            // Unknown outcome, not a failed one: the grant may already be committed. Each compensation
            // consults its own ledger and undoes only what was really applied.
            startCompensation(saga)
        } catch (e: Exception) {
            // A lock timeout, a lost connection or a shutdown decides nothing about the order. The saga
            // stays IN_PROGRESS and a retry with the same key resumes it.
            if (isInfrastructureFailure(e)) throw e
            startCompensation(saga)
            throw e
        }
    }

    private fun startCompensation(saga: SagaTransaction) {
        // Committed before anything is undone. From here on no step can move the saga forward, and
        // whoever resumes it knows the direction.
        if (moveStatus(saga.idempotencyKey, SAGA_IN_PROGRESS, SAGA_COMPENSATING)) runCompensation(saga)
    }

    /** If this fails halfway the saga stays COMPENSATING, and whoever resumes it skips what is done. */
    private fun runCompensation(saga: SagaTransaction) {
        val key = saga.idempotencyKey
        try {
            // The amounts only satisfy the signatures: every step undoes what its ledger recorded.
            retryTransient { pointsService.revoke(key, UNKNOWN_USER, pointsFor(saga.amount)) }
            retryTransient { paymentService.refund(key, saga.amount) }
            retryTransient { stockReservationService.release(key, DEFAULT_SKU, 1) }
            moveStatus(key, SAGA_COMPENSATING, SAGA_COMPENSATED)
        } catch (e: SagaPhaseChangedException) {
            // Another request finished the compensation first.
        }
    }

    private fun moveStatus(idempotencyKey: String, expected: String, next: String): Boolean =
        retryTransient {
            sagaTransactionRepository.transition(idempotencyKey, expected, next, clock.nowMillis()) == 1
        }

    private fun requireNoCallerTransaction() {
        check(!TransactionSynchronizationManager.isActualTransactionActive()) {
            "A saga must not run inside a caller's transaction: every step has to commit on its own"
        }
    }

    companion object {
        const val DEFAULT_SKU = "SKU-CHECKOUT-001"

        private val FINAL_STATUSES = setOf(SAGA_COMPLETED, SAGA_COMPENSATED)

        /** revoke() takes the user from the points ledger, so the compensation does not need to know it. */
        private const val UNKNOWN_USER = 0L

        /** A saga without a heartbeat for this long has lost its request. Shorter than the wait below. */
        private const val STALL_MILLIS = 5_000L
        private const val OUTCOME_WAIT_MILLIS = 10_000L

        private const val POLL_INITIAL_MILLIS = 20L
        private const val POLL_MAX_MILLIS = 500L

        private const val ABANDONED_MILLIS = 600_000L

        fun pointsFor(amount: Long): Long = amount / 10
    }
}
