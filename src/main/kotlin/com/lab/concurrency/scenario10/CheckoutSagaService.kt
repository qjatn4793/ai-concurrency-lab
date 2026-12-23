package com.lab.concurrency.scenario10

import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional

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
 */
@Service
class CheckoutSagaService(
    private val sagaTransactionRepository: SagaTransactionRepository,
    private val stockReservationService: StockReservationService,
    private val paymentService: PaymentService,
    private val pointsService: PointsService,
) {

    @Transactional
    fun checkout(
        orderId: String,
        idempotencyKey: String,
        amount: Long,
        userId: Long = 1L,
        failPointsGrant: Boolean = false,
    ): SagaResult {
        val existing = sagaTransactionRepository.findById(idempotencyKey).orElse(null)
        if (existing != null && existing.status == SAGA_COMPLETED) {
            return SagaResult(idempotencyKey, existing.status, existing.amount)
        }

        // Step 1 — reserve stock.
        stockReservationService.reserve(idempotencyKey, DEFAULT_SKU, 1)

        // Step 2 — charge payment.
        paymentService.charge(idempotencyKey, orderId, amount)

        // Step 3 — grant points. The call may time out after the grant was already committed.
        try {
            pointsService.grant(idempotencyKey, userId, pointsFor(amount), failPointsGrant)
        } catch (e: PointsGrantTimeoutException) {
            sagaTransactionRepository.save(
                SagaTransaction(
                    idempotencyKey = idempotencyKey,
                    orderId = orderId,
                    amount = amount,
                    status = SAGA_COMPENSATED,
                    updatedAt = System.currentTimeMillis(),
                )
            )
            return SagaResult(idempotencyKey, SAGA_COMPENSATED, amount)
        }

        sagaTransactionRepository.save(
            SagaTransaction(
                idempotencyKey = idempotencyKey,
                orderId = orderId,
                amount = amount,
                status = SAGA_COMPLETED,
                updatedAt = System.currentTimeMillis(),
            )
        )
        return SagaResult(idempotencyKey, SAGA_COMPLETED, amount)
    }

    companion object {
        const val DEFAULT_SKU = "SKU-CHECKOUT-001"

        fun pointsFor(amount: Long): Long = amount / 10
    }
}
