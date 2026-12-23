package com.lab.concurrency.scenario10

import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional

/**
 * Scenario 10 — saga step 2: charge payment (and its compensation, refund).
 * Idempotent per Idempotency-Key; unique constraints are the backstop; the refund amount comes
 * from the CHARGE ledger entry, not from the caller.
 */
@Service
class PaymentService(
    private val paymentRepository: SagaPaymentRepository,
    private val ledgerRepository: PaymentLedgerRepository,
) {

    @Transactional
    fun charge(idempotencyKey: String, orderId: String, amount: Long) {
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

    /** Compensation. No-op if nothing was charged for the key or it was already refunded. */
    @Transactional
    fun refund(idempotencyKey: String, amount: Long) {
        require(amount >= 0) { "amount must not be negative" }
        val ledger = ledgerRepository.findAllByIdempotencyKey(idempotencyKey)
        val charge = ledger.firstOrNull { it.entryType == CHARGE } ?: return
        if (ledger.any { it.entryType == REFUND }) return

        paymentRepository.findAllByIdempotencyKey(idempotencyKey).forEach {
            it.status = REFUNDED
            paymentRepository.save(it)
        }
        ledgerRepository.save(
            PaymentLedger(
                idempotencyKey = idempotencyKey,
                entryType = REFUND,
                amount = charge.amount,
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
