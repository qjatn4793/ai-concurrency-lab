package com.lab.concurrency.scenario10

import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional

/**
 * Scenario 10 — saga step 2: charge payment (and its compensation, refund).
 * Both directions are idempotent per Idempotency-Key, so a resumed saga can call them again.
 */
@Service
class PaymentService(
    private val paymentRepository: SagaPaymentRepository,
    private val ledgerRepository: PaymentLedgerRepository,
) {

    /** No-op when [idempotencyKey] has already been charged. */
    @Transactional
    fun charge(idempotencyKey: String, orderId: String, amount: Long) {
        if (paymentRepository.findAllByIdempotencyKey(idempotencyKey).isNotEmpty()) return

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

    /** No-op when nothing is currently charged for [idempotencyKey]. */
    @Transactional
    fun refund(idempotencyKey: String, amount: Long) {
        val charged = paymentRepository.findAllByIdempotencyKey(idempotencyKey).filter { it.status == CHARGED }
        if (charged.isEmpty()) return

        charged.forEach {
            it.status = REFUNDED
            paymentRepository.save(it)
        }
        ledgerRepository.save(
            PaymentLedger(
                idempotencyKey = idempotencyKey,
                entryType = REFUND,
                amount = amount,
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
