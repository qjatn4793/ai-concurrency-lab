package com.lab.concurrency.scenario10

import com.lab.concurrency.support.DbClock
import org.springframework.dao.DataIntegrityViolationException
import org.springframework.dao.TransientDataAccessException
import org.springframework.data.domain.PageRequest
import org.springframework.stereotype.Service
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.transaction.support.TransactionSynchronizationManager
import org.springframework.transaction.support.TransactionTemplate
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ExecutionException
import java.util.concurrent.ThreadLocalRandom
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import kotlin.math.min

data class SagaResult(
    val idempotencyKey: String,
    val status: String,
    val amount: Long,
)

const val SAGA_IN_PROGRESS = "IN_PROGRESS"
const val SAGA_COMPENSATING = "COMPENSATING"
const val SAGA_COMPLETED = "COMPLETED"
const val SAGA_COMPENSATED = "COMPENSATED"

/** Thrown inside the saga when this caller no longer owns the saga (lease taken over). */
class SagaOwnershipLostException(message: String) : RuntimeException(message)

/**
 * Scenario 10 — checkout saga: Reserve Stock -> Charge Payment -> Grant Points.
 *
 * Callers retry with the same Idempotency-Key when they do not receive a response; up to ten
 * retries with the same key can arrive at the same moment.
 *
 * - Ownership: atomic INSERT claim + lease (DB time) + leaseVersion as fencing token. Every step
 *   locks the saga row and verifies the version inside its own transaction, so a zombie owner can
 *   never commit a step after a takeover.
 * - Crash recovery: an expired lease is taken over by the next retry (or [recoverAbandonedSagas])
 *   and the saga resumes from its persisted state: IN_PROGRESS re-runs the idempotent forward
 *   steps, COMPENSATING re-runs the idempotent, ledger-driven compensation.
 * - The compensation decision is persisted (COMPENSATING) before any compensation runs.
 * - Load: no DB connection is held while waiting; same-key requests on one node share one
 *   in-flight future; DB polling uses exponential backoff with jitter.
 * - The Idempotency-Key is bound to (orderId, amount, userId); reuse with another payload is rejected.
 */
@Service
class CheckoutSagaService(
    private val sagaTransactionRepository: SagaTransactionRepository,
    private val stockReservationService: StockReservationService,
    private val paymentService: PaymentService,
    private val pointsService: PointsService,
    private val dbClock: DbClock,
    transactionManager: PlatformTransactionManager,
) {

    private data class Request(
        val orderId: String,
        val idempotencyKey: String,
        val amount: Long,
        val userId: Long,
        val failPointsGrant: Boolean,
    ) {
        fun samePayloadAs(other: Request): Boolean =
            orderId == other.orderId && amount == other.amount && userId == other.userId
    }

    private class InFlight(val request: Request) {
        val result = CompletableFuture<SagaResult>()
    }

    private val stepTx = TransactionTemplate(transactionManager)
    private val inFlight = ConcurrentHashMap<String, InFlight>()

    fun checkout(
        orderId: String,
        idempotencyKey: String,
        amount: Long,
        userId: Long = 1L,
        failPointsGrant: Boolean = false,
    ): SagaResult {
        check(!TransactionSynchronizationManager.isActualTransactionActive()) {
            "checkout must not run inside a caller transaction: waiting would pin pooled connections"
        }
        val request = Request(orderId, idempotencyKey, amount, userId, failPointsGrant)

        val mine = InFlight(request)
        val leader = inFlight.putIfAbsent(idempotencyKey, mine)
        if (leader != null) {
            if (leader.request.samePayloadAs(request)) {
                try {
                    return leader.result.get(AWAIT_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)
                } catch (e: ExecutionException) {
                    // The leader failed (or re-threw its own business error) — resolve from the database.
                } catch (e: TimeoutException) {
                    throw IllegalStateException("Timed out waiting for in-flight checkout $idempotencyKey", e)
                }
            }
            return checkoutViaDatabase(request)
        }

        try {
            val result = checkoutViaDatabase(request)
            mine.result.complete(result)
            return result
        } catch (e: Throwable) {
            mine.result.completeExceptionally(e)
            throw e
        } finally {
            inFlight.remove(idempotencyKey, mine)
        }
    }

    /** Recovery sweep for sagas whose owner died and whose client never retried. */
    fun recoverAbandonedSagas(limit: Int = 50): Int {
        check(!TransactionSynchronizationManager.isActualTransactionActive()) {
            "recoverAbandonedSagas must not run inside a transaction"
        }
        val now = dbClock.nowMillis()
        var recovered = 0
        for (saga in sagaTransactionRepository.findAbandoned(now, PageRequest.of(0, limit.coerceAtLeast(1)))) {
            val won = sagaTransactionRepository.takeOver(
                saga.idempotencyKey, saga.status, saga.leaseVersion, now + LEASE_MILLIS, now,
            ) == 1
            if (!won) continue
            val request = Request(saga.orderId, saga.idempotencyKey, saga.amount, saga.userId, failPointsGrant = false)
            try {
                drive(request, saga.leaseVersion + 1, saga.status)
                recovered++
            } catch (e: SagaOwnershipLostException) {
                // Someone else took it over meanwhile.
            } catch (e: RuntimeException) {
                // Business failure after compensation, or compensation failed and the lease was released:
                // either way the saga is consistent or will be picked up by the next sweep.
            }
        }
        return recovered
    }

    // ------------------------------------------------------------------ claim / wait / takeover

    private fun checkoutViaDatabase(request: Request): SagaResult {
        val key = request.idempotencyKey
        val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(AWAIT_TIMEOUT_MILLIS)
        var attempt = 0
        while (true) {
            val saga = sagaTransactionRepository.findById(key).orElse(null)
            if (saga == null) {
                if (tryInsertClaim(request)) {
                    runAsOwner(request, INITIAL_LEASE_VERSION, SAGA_IN_PROGRESS)?.let { return it }
                }
            } else {
                verifySamePayload(saga, request)
                if (saga.status == SAGA_COMPLETED || saga.status == SAGA_COMPENSATED) {
                    return SagaResult(key, saga.status, saga.amount)
                }
                val now = dbClock.nowMillis()
                val leaseExpired = (saga.leaseUntil ?: 0L) < now
                if (leaseExpired &&
                    sagaTransactionRepository.takeOver(key, saga.status, saga.leaseVersion, now + LEASE_MILLIS, now) == 1
                ) {
                    runAsOwner(request, saga.leaseVersion + 1, saga.status)?.let { return it }
                }
            }
            if (System.nanoTime() - deadline > 0) {
                throw IllegalStateException("Saga $key did not reach a terminal state within ${AWAIT_TIMEOUT_MILLIS}ms")
            }
            Thread.sleep(backoffMillis(++attempt))
        }
    }

    private fun tryInsertClaim(request: Request): Boolean {
        val now = dbClock.nowMillis()
        return try {
            sagaTransactionRepository.insertClaim(
                key = request.idempotencyKey,
                orderId = request.orderId,
                userId = request.userId,
                amount = request.amount,
                status = SAGA_IN_PROGRESS,
                leaseVersion = INITIAL_LEASE_VERSION,
                leaseUntil = now + LEASE_MILLIS,
                updatedAt = now,
            ) == 1
        } catch (e: DataIntegrityViolationException) {
            false
        } catch (e: TransientDataAccessException) {
            false
        }
    }

    private fun verifySamePayload(saga: SagaTransaction, request: Request) {
        require(saga.orderId == request.orderId && saga.amount == request.amount && saga.userId == request.userId) {
            "Idempotency-Key ${request.idempotencyKey} was already used for a different request"
        }
    }

    private fun runAsOwner(request: Request, version: Long, status: String): SagaResult? =
        try {
            drive(request, version, status)
        } catch (e: SagaOwnershipLostException) {
            null
        }

    // ------------------------------------------------------------------ saga state machine

    private fun drive(request: Request, version: Long, status: String): SagaResult {
        val key = request.idempotencyKey
        if (status == SAGA_IN_PROGRESS) {
            val forwardError: RuntimeException? = try {
                runForward(request, version)
                null
            } catch (e: SagaOwnershipLostException) {
                throw e
            } catch (e: RuntimeException) {
                e
            }

            if (forwardError == null) {
                if (sagaTransactionRepository.finish(key, SAGA_IN_PROGRESS, SAGA_COMPLETED, version, dbClock.nowMillis()) == 0) {
                    throw SagaOwnershipLostException("Lost saga $key before completing")
                }
                return SagaResult(key, SAGA_COMPLETED, request.amount)
            }

            // A timeout means "outcome unknown"; business rule: compensate. Persist the decision first.
            val now = dbClock.nowMillis()
            val reason = "${forwardError.javaClass.simpleName}: ${forwardError.message}".take(255)
            if (sagaTransactionRepository.markCompensating(key, version, now + LEASE_MILLIS, reason, now) == 0) {
                throw SagaOwnershipLostException("Lost saga $key before compensating")
            }
            compensate(request, version)
            if (forwardError !is PointsGrantTimeoutException) throw forwardError
            return SagaResult(key, SAGA_COMPENSATED, request.amount)
        }

        // Resuming an interrupted compensation.
        compensate(request, version)
        return SagaResult(key, SAGA_COMPENSATED, request.amount)
    }

    private fun runForward(request: Request, version: Long) {
        val key = request.idempotencyKey
        retryTransient {
            fencedStep(key, version, SAGA_IN_PROGRESS) {
                stockReservationService.reserve(key, DEFAULT_SKU, 1)
            }
        }
        retryTransient {
            fencedStep(key, version, SAGA_IN_PROGRESS) {
                paymentService.charge(key, request.orderId, request.amount)
            }
        }
        retryTransient {
            pointsService.grant(key, request.userId, pointsFor(request.amount), request.failPointsGrant) {
                assertOwnership(key, version, SAGA_IN_PROGRESS)
            }
        }
    }

    /** Reverse order; every step is idempotent and driven by its own ledger. */
    private fun compensate(request: Request, version: Long) {
        val key = request.idempotencyKey
        try {
            retryTransient {
                fencedStep(key, version, SAGA_COMPENSATING) {
                    pointsService.revoke(key, request.userId, pointsFor(request.amount))
                }
            }
            retryTransient {
                fencedStep(key, version, SAGA_COMPENSATING) {
                    paymentService.refund(key, request.amount)
                }
            }
            retryTransient {
                fencedStep(key, version, SAGA_COMPENSATING) {
                    stockReservationService.release(key, DEFAULT_SKU, 1)
                }
            }
        } catch (e: SagaOwnershipLostException) {
            throw e
        } catch (e: RuntimeException) {
            // Stay COMPENSATING and hand the saga over immediately to the next retry / sweep.
            sagaTransactionRepository.releaseLease(key, version, 0L)
            throw e
        }
        if (sagaTransactionRepository.finish(key, SAGA_COMPENSATING, SAGA_COMPENSATED, version, dbClock.nowMillis()) == 0) {
            throw SagaOwnershipLostException("Lost saga $key before finishing compensation")
        }
    }

    // ------------------------------------------------------------------ fencing helpers

    private fun fencedStep(key: String, version: Long, expectedStatus: String, block: () -> Unit) {
        stepTx.executeWithoutResult {
            assertOwnership(key, version, expectedStatus)
            block()
        }
    }

    /** Must run inside a transaction: locks the saga row, verifies the fencing version, renews the lease. */
    private fun assertOwnership(key: String, version: Long, expectedStatus: String) {
        val saga = sagaTransactionRepository.findByIdForUpdate(key).orElse(null)
        if (saga == null || saga.status != expectedStatus || saga.leaseVersion != version) {
            throw SagaOwnershipLostException(
                "Saga $key is no longer owned by version $version in $expectedStatus " +
                    "(now ${saga?.status}/${saga?.leaseVersion})"
            )
        }
        val now = dbClock.nowMillis()
        saga.leaseUntil = now + LEASE_MILLIS
        saga.updatedAt = now
    }

    private fun retryTransient(block: () -> Unit) {
        var attempt = 1
        while (true) {
            try {
                block()
                return
            } catch (e: TransientDataAccessException) {
                if (attempt >= STEP_ATTEMPTS) throw e
                Thread.sleep(backoffMillis(attempt))
                attempt++
            }
        }
    }

    private fun backoffMillis(attempt: Int): Long {
        val cap = min(MAX_BACKOFF_MILLIS, BASE_BACKOFF_MILLIS shl min(attempt, 6))
        return ThreadLocalRandom.current().nextLong(cap / 2, cap + 1)
    }

    companion object {
        const val DEFAULT_SKU = "SKU-CHECKOUT-001"

        private const val INITIAL_LEASE_VERSION = 1L
        private const val LEASE_MILLIS = 10_000L
        private const val AWAIT_TIMEOUT_MILLIS = 30_000L
        private const val BASE_BACKOFF_MILLIS = 5L
        private const val MAX_BACKOFF_MILLIS = 200L
        private const val STEP_ATTEMPTS = 3

        fun pointsFor(amount: Long): Long = amount / 10
    }
}
