package com.lab.concurrency.scenario10

import jakarta.persistence.LockModeType
import org.springframework.data.jpa.repository.JpaRepository
import org.springframework.data.jpa.repository.Lock
import org.springframework.data.jpa.repository.Modifying
import org.springframework.data.jpa.repository.Query
import org.springframework.data.repository.query.Param
import org.springframework.transaction.annotation.Transactional
import java.util.Optional

interface SagaStockRepository : JpaRepository<SagaStock, String> {

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select s from SagaStock s where s.sku = :sku")
    fun findByIdForUpdate(@Param("sku") sku: String): Optional<SagaStock>
}

interface StockMovementRepository : JpaRepository<StockMovement, Long> {

    fun findAllByIdempotencyKey(idempotencyKey: String): List<StockMovement>

    fun existsByIdempotencyKeyAndMovementType(idempotencyKey: String, movementType: String): Boolean
}

interface SagaPaymentRepository : JpaRepository<SagaPayment, Long> {

    fun findAllByIdempotencyKey(idempotencyKey: String): List<SagaPayment>

    fun existsByIdempotencyKey(idempotencyKey: String): Boolean
}


interface PaymentLedgerRepository : JpaRepository<PaymentLedger, Long> {

    fun findAllByIdempotencyKey(idempotencyKey: String): List<PaymentLedger>

    fun existsByIdempotencyKeyAndEntryType(idempotencyKey: String, entryType: String): Boolean
}

interface PointsAccountRepository : JpaRepository<PointsAccount, Long> {

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select a from PointsAccount a where a.userId = :userId")
    fun findByIdForUpdate(@Param("userId") userId: Long): Optional<PointsAccount>
}

interface PointsLedgerRepository : JpaRepository<PointsLedger, Long> {

    fun findAllByIdempotencyKey(idempotencyKey: String): List<PointsLedger>

    fun existsByIdempotencyKeyAndEntryType(idempotencyKey: String, entryType: String): Boolean
}

interface SagaTransactionRepository : JpaRepository<SagaTransaction, String> {

    /** Atomic claim of an Idempotency-Key. Plain INSERT: a duplicate key fails, it never overwrites. */
    @Transactional
    @Modifying
    @Query(
        value = "insert into saga_transactions (idempotency_key, order_id, amount, status, updated_at) " +
            "values (:key, :orderId, :amount, :status, :updatedAt)",
        nativeQuery = true,
    )
    fun insertClaim(

        @Param("key") key: String,
        @Param("orderId") orderId: String,
        @Param("amount") amount: Long,
        @Param("status") status: String,
        @Param("updatedAt") updatedAt: Long,
    ): Int

    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
        "update SagaTransaction s set s.status = :toStatus, s.updatedAt = :now " +
            "where s.idempotencyKey = :key and s.status = :fromStatus"
    )
    fun transition(
        @Param("key") key: String,
        @Param("fromStatus") fromStatus: String,
        @Param("toStatus") toStatus: String,
        @Param("now") now: Long,
    ): Int
}
