package com.lab.concurrency.scenario10

import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional

/**
 * Scenario 10 — saga step 2: charge payment (and its compensation, refund).
 * Both operations are idempotent per Idempotency-Key.
 */
@Service
class PaymentService(
    private val paymentRepository: SagaPaymentRepository,
    private val ledgerRepository: PaymentLedgerRepository,
    private val sagaStepGuard: SagaStepGuard,
) {

    @Transactional
    fun charge(idempotencyKey: String, orderId: String, amount: Long) {
        sagaStepGuard.enter(idempotencyKey, SAGA_IN_PROGRESS)

        // The unique key on saga_payments is what stops a concurrent duplicate that gets past this check.
        if (paymentRepository.existsByIdempotencyKey(idempotencyKey)) return

        paymentRepository.save(
            SagaPayment(
                idempotencyKey = idempotencyKey,
                orderId = orderId,
                amount = amount,
                status = CHARGED,
            )
        )
        ledgerRepository.save(
            PaymentLedger(
                idempotencyKey = idempotencyKey,
                entryType = CHARGE,
                amount = amount,
            )
        )
    }

    /** Refunds the amount that was recorded by [charge]; [amount] itself is not trusted for the undo. */
    @Transactional
    fun refund(idempotencyKey: String, amount: Long) {
        sagaStepGuard.enter(idempotencyKey, SAGA_COMPENSATING)

        val payment = paymentRepository.findAllByIdempotencyKey(idempotencyKey).singleOrNull() ?: return
        // CHARGED -> REFUNDED happens once. 0 rows: already refunded.
        if (paymentRepository.changeStatus(idempotencyKey, CHARGED, REFUNDED) == 0) return

        ledgerRepository.save(
            PaymentLedger(
                idempotencyKey = idempotencyKey,
                entryType = REFUND,
                amount = payment.amount,
            )
        )
    }

    companion object {
        const val CHARGED = "CHARGED"
        const val REFUNDED = "REFUNDED"
        const val CHARGE = "CHARGE"
        const val REFUND = "REFUND"
    }
}
