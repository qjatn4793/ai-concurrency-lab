package com.lab.concurrency.scenario10

import org.springframework.data.jpa.repository.JpaRepository
import org.springframework.data.jpa.repository.Modifying
import org.springframework.data.jpa.repository.Query
import org.springframework.data.repository.query.Param
import org.springframework.transaction.annotation.Transactional

interface SagaStockRepository : JpaRepository<SagaStock, String> {

    /**
     * Atomic conditional decrement: safe under concurrent reservations for different keys.
     * Returns 1 if the stock was decremented, 0 if there was not enough stock.
     */
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Transactional
    @Query("update SagaStock s set s.available = s.available - :quantity where s.sku = :sku and s.available >= :quantity")
    fun decrementIfEnough(@Param("sku") sku: String, @Param("quantity") quantity: Int): Int

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Transactional
    @Query("update SagaStock s set s.available = s.available + :quantity where s.sku = :sku")
    fun increment(@Param("sku") sku: String, @Param("quantity") quantity: Int): Int
}

interface StockMovementRepository : JpaRepository<StockMovement, Long> {

    fun findAllByIdempotencyKey(idempotencyKey: String): List<StockMovement>
}

interface SagaPaymentRepository : JpaRepository<SagaPayment, Long> {

    fun findAllByIdempotencyKey(idempotencyKey: String): List<SagaPayment>
}

interface PaymentLedgerRepository : JpaRepository<PaymentLedger, Long> {

    fun findAllByIdempotencyKey(idempotencyKey: String): List<PaymentLedger>
}

interface PointsAccountRepository : JpaRepository<PointsAccount, Long>

interface PointsLedgerRepository : JpaRepository<PointsLedger, Long> {

    fun findAllByIdempotencyKey(idempotencyKey: String): List<PointsLedger>
}

interface SagaTransactionRepository : JpaRepository<SagaTransaction, String> {

    /**
     * INSERT-only claim: unlike save/merge, this never turns into an UPDATE of an existing row,
     * so exactly one caller wins the Idempotency-Key and every other one fails with a
     * DataIntegrityViolationException (primary key violation).
     */
    @Modifying
    @Transactional
    @Query(
        value = "insert into saga_transactions (idempotency_key, order_id, amount, status, updated_at) " +
            "values (:idempotencyKey, :orderId, :amount, 'IN_PROGRESS', :updatedAt)",
        nativeQuery = true,
    )
    fun insertClaim(
        @Param("idempotencyKey") idempotencyKey: String,
        @Param("orderId") orderId: String,
        @Param("amount") amount: Long,
        @Param("updatedAt") updatedAt: Long,
    ): Int
}
