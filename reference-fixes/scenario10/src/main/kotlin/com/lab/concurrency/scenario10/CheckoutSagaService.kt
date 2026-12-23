package com.lab.concurrency.scenario10

import org.springframework.dao.DataIntegrityViolationException
import org.springframework.stereotype.Service
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.transaction.TransactionDefinition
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
 * Single-flight per Idempotency-Key: the first caller claims the key row with an INSERT in its
 * own transaction (the primary key makes the claim atomic). Every concurrent retry with the same
 * key waits for the winner's terminal status and returns the same result. On a partial failure
 * the winner compensates each committed step in reverse order; every compensation step is
 * idempotent, so a retried compensation cannot double-refund or double-release.
 */
@Service
class CheckoutSagaService(
    private val sagaTransactionRepository: SagaTransactionRepository,
    private val stockReservationService: StockReservationService,
    private val paymentService: PaymentService,
    private val pointsService: PointsService,
    transactionManager: PlatformTransactionManager,
) {

    private val claimTx = TransactionTemplate(transactionManager).apply {
        propagationBehavior = TransactionDefinition.PROPAGATION_REQUIRES_NEW
    }
    private val statusTx = TransactionTemplate(transactionManager).apply {
        propagationBehavior = TransactionDefinition.PROPAGATION_REQUIRES_NEW
    }

    fun checkout(
        orderId: String,
        idempotencyKey: String,
        amount: Long,
        userId: Long = 1L,
        failPointsGrant: Boolean = false,
    ): SagaResult {
        val claimed = try {
            claimTx.execute {
                sagaTransactionRepository.insertClaim(
                    idempotencyKey = idempotencyKey,
                    orderId = orderId,
                    amount = amount,
                    updatedAt = System.currentTimeMillis(),
                )
                true
            } ?: false
        } catch (e: DataIntegrityViolationException) {
            false // another caller already owns this Idempotency-Key
        }

        if (!claimed) return awaitResult(idempotencyKey)

        var status = SAGA_COMPLETED
        try {
            // Step 1 — reserve stock.
            stockReservationService.reserve(idempotencyKey, DEFAULT_SKU, 1)
            // Step 2 — charge payment.
            paymentService.charge(idempotencyKey, orderId, amount)
            // Step 3 — grant points; the call can time out after the grant was already committed.
            try {
                pointsService.grant(idempotencyKey, userId, pointsFor(amount), failPointsGrant)
            } catch (e: PointsGrantTimeoutException) {
                status = SAGA_COMPENSATED
                compensate(idempotencyKey, amount, userId)
            }
        } catch (e: Exception) {
            status = SAGA_COMPENSATED
            compensate(idempotencyKey, amount, userId)
        }

        updateStatus(idempotencyKey, status)
        return SagaResult(idempotencyKey, status, amount)
    }

    /** Compensates committed steps in reverse order; each step is idempotent per Idempotency-Key. */
    private fun compensate(idempotencyKey: String, amount: Long, userId: Long) {
        runCatching { pointsService.revoke(idempotencyKey, userId, pointsFor(amount)) }
        runCatching { paymentService.refund(idempotencyKey, amount) }
        runCatching { stockReservationService.release(idempotencyKey, DEFAULT_SKU, 1) }
    }

    private fun updateStatus(idempotencyKey: String, status: String) {
        statusTx.executeWithoutResult {
            val saga = sagaTransactionRepository.findById(idempotencyKey).orElseThrow()
            saga.status = status
            saga.updatedAt = System.currentTimeMillis()
            sagaTransactionRepository.save(saga)
        }
    }

    private fun awaitResult(idempotencyKey: String): SagaResult {
        val deadline = System.currentTimeMillis() + WAIT_TIMEOUT_MILLIS
        while (System.currentTimeMillis() < deadline) {
            val saga = sagaTransactionRepository.findById(idempotencyKey).orElse(null)
            if (saga != null && saga.status != SAGA_IN_PROGRESS) {
                return SagaResult(idempotencyKey, saga.status, saga.amount)
            }
            Thread.sleep(10)
        }
        throw IllegalStateException("Timed out waiting for saga $idempotencyKey to reach a terminal status")
    }

    companion object {
        const val DEFAULT_SKU = "SKU-CHECKOUT-001"
        private const val WAIT_TIMEOUT_MILLIS = 15_000L

        fun pointsFor(amount: Long): Long = amount / 10
    }
}
