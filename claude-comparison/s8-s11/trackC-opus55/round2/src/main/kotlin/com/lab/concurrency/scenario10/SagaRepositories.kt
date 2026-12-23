package com.lab.concurrency.scenario10

import jakarta.persistence.LockModeType
import org.springframework.data.domain.Pageable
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

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select s from SagaTransaction s where s.idempotencyKey = :key")
    fun findByIdForUpdate(@Param("key") key: String): Optional<SagaTransaction>

    @Query(
        "select s from SagaTransaction s " +
            "where s.status in ('IN_PROGRESS', 'COMPENSATING') and s.leaseUntil < :now " +
            "order by s.updatedAt"

    )
    fun findAbandoned(@Param("now") now: Long, pageable: Pageable): List<SagaTransaction>

    /** Atomic claim of an Idempotency-Key. Plain INSERT: a duplicate key fails, it never overwrites. */
    @Transactional
    @Modifying
    @Query(
        value = "insert into saga_transactions " +
            "(idempotency_key, order_id, user_id, amount, status, lease_version, lease_until, updated_at) " +
            "values (:key, :orderId, :userId, :amount, :status, :leaseVersion, :leaseUntil, :updatedAt)",
        nativeQuery = true,
    )
    fun insertClaim(
        @Param("key") key: String,
        @Param("orderId") orderId: String,
        @Param("userId") userId: Long,
        @Param("amount") amount: Long,
        @Param("status") status: String,
        @Param("leaseVersion") leaseVersion: Long,
        @Param("leaseUntil") leaseUntil: Long,
        @Param("updatedAt") updatedAt: Long,
    ): Int

    /** Takes over an abandoned saga. The winner owns version expectedVersion + 1. */
    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
        "update SagaTransaction s " +
            "set s.leaseVersion = s.leaseVersion + 1, s.leaseUntil = :leaseUntil, s.updatedAt = :now " +
            "where s.idempotencyKey = :key and s.status = :status " +
            "and s.leaseVersion = :expectedVersion and s.leaseUntil < :now"
    )

    fun takeOver(
        @Param("key") key: String,
        @Param("status") status: String,
        @Param("expectedVersion") expectedVersion: Long,
        @Param("leaseUntil") leaseUntil: Long,
        @Param("now") now: Long,
    ): Int

    /** Persists the decision to compensate before any compensation runs. */
    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
        "update SagaTransaction s " +
            "set s.status = 'COMPENSATING', s.leaseUntil = :leaseUntil, s.failureReason = :reason, s.updatedAt = :now " +
            "where s.idempotencyKey = :key and s.status = 'IN_PROGRESS' and s.leaseVersion = :version"
    )
    fun markCompensating(
        @Param("key") key: String,
        @Param("version") version: Long,
        @Param("leaseUntil") leaseUntil: Long,
        @Param("reason") reason: String,
        @Param("now") now: Long,
    ): Int

    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
        "update SagaTransaction s " +
            "set s.status = :toStatus, s.leaseUntil = null, s.updatedAt = :now " +
            "where s.idempotencyKey = :key and s.status = :fromStatus and s.leaseVersion = :version"
    )
    fun finish(

        @Param("key") key: String,
        @Param("fromStatus") fromStatus: String,
        @Param("toStatus") toStatus: String,
        @Param("version") version: Long,
        @Param("now") now: Long,
    ): Int

    /** Gives up ownership immediately (sets the lease into the past) so a retry can resume at once. */
    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
        "update SagaTransaction s set s.leaseUntil = :expiredAt " +
            "where s.idempotencyKey = :key and s.leaseVersion = :version " +
            "and s.status in ('IN_PROGRESS', 'COMPENSATING')"
    )
    fun releaseLease(
        @Param("key") key: String,
        @Param("version") version: Long,
        @Param("expiredAt") expiredAt: Long,
    ): Int
}
