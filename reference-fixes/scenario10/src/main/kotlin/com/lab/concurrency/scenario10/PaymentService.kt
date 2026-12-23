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
) {

    @Transactional
    fun charge(idempotencyKey: String, orderId: String, amount: Long) {
        val ledgers = ledgerRepository.findAllByIdempotencyKey(idempotencyKey)
        if (ledgers.any { it.entryType == CHARGE }) return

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

    @Transactional
    fun refund(idempotencyKey: String, amount: Long) {
        val ledgers = ledgerRepository.findAllByIdempotencyKey(idempotencyKey)
        if (ledgers.any { it.entryType == REFUND }) return
        if (ledgers.none { it.entryType == CHARGE }) return // nothing was charged

        val payments = paymentRepository.findAllByIdempotencyKey(idempotencyKey)
        payments.forEach {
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
