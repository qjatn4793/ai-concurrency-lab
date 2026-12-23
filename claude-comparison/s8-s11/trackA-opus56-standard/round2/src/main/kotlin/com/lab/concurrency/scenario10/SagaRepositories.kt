package com.lab.concurrency.scenario10

import org.springframework.data.domain.Pageable
import org.springframework.data.jpa.repository.JpaRepository
import org.springframework.data.jpa.repository.Modifying
import org.springframework.data.jpa.repository.Query
import org.springframework.data.repository.query.Param
import org.springframework.transaction.annotation.Propagation
import org.springframework.transaction.annotation.Transactional

interface SagaStockRepository : JpaRepository<SagaStock, String> {

    /** Atomic check-and-decrement. Returns 0 when the stock is missing or insufficient. */
    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
        """
        update SagaStock s
           set s.available = s.available - :requested
         where s.sku = :sku
           and s.available >= :requested
        """
    )
    fun decreaseIfAvailable(@Param("sku") sku: String, @Param("requested") requested: Int): Int

    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query("update SagaStock s set s.available = s.available + :returned where s.sku = :sku")
    fun increase(@Param("sku") sku: String, @Param("returned") returned: Int): Int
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

interface PointsAccountRepository : JpaRepository<PointsAccount, Long> {

    /** Plain INSERT in its own transaction, so that a duplicate key stays contained. */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    @Modifying
    @Query(
        value = "insert into saga_points_accounts (user_id, balance) values (:userId, 0)",
        nativeQuery = true,
    )
    fun insertEmpty(@Param("userId") userId: Long): Int

    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query("update PointsAccount a set a.balance = a.balance + :delta where a.userId = :userId")
    fun addToBalance(@Param("userId") userId: Long, @Param("delta") delta: Long): Int
}

interface PointsLedgerRepository : JpaRepository<PointsLedger, Long> {


    fun findAllByIdempotencyKey(idempotencyKey: String): List<PointsLedger>
}

interface SagaTransactionRepository : JpaRepository<SagaTransaction, String> {

    /**
     * Claims the Idempotency-Key. Commits immediately so that concurrent retries see the claim,
     * and fails with a duplicate key for everyone but the first caller.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    @Modifying
    @Query(
        value = """
            insert into saga_transactions
                (idempotency_key, order_id, user_id, amount, status, execution_epoch, lease_until, updated_at)
            values
                (:idempotencyKey, :orderId, :userId, :amount, 'IN_PROGRESS', 1, :leaseUntil, :nowMillis)
        """,
        nativeQuery = true,
    )
    fun insertInProgress(
        @Param("idempotencyKey") idempotencyKey: String,
        @Param("orderId") orderId: String,
        @Param("userId") userId: Long,
        @Param("amount") amount: Long,
        @Param("leaseUntil") leaseUntil: Long,
        @Param("nowMillis") nowMillis: Long,
    ): Int

    /** Takes over an unfinished saga whose lease expired. Exactly one contender gets 1 back. */
    @Transactional

    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
        """
        update SagaTransaction t
           set t.executionEpoch = t.executionEpoch + 1,
               t.leaseUntil = :newLeaseUntil,
               t.updatedAt = :nowMillis
         where t.idempotencyKey = :idempotencyKey
           and t.executionEpoch = :observedEpoch
           and t.status = :observedStatus
           and t.leaseUntil < :nowMillis
        """
    )
    fun takeOver(
        @Param("idempotencyKey") idempotencyKey: String,
        @Param("observedEpoch") observedEpoch: Long,
        @Param("observedStatus") observedStatus: String,
        @Param("newLeaseUntil") newLeaseUntil: Long,
        @Param("nowMillis") nowMillis: Long,
    ): Int

    /** Ownership check plus lease renewal. Returns 0 when the caller no longer owns the saga. */
    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
        """
        update SagaTransaction t
           set t.leaseUntil = :newLeaseUntil,
               t.updatedAt = :nowMillis
         where t.idempotencyKey = :idempotencyKey
           and t.executionEpoch = :heldEpoch
           and t.status = :expectedStatus

        """
    )
    fun renewLease(
        @Param("idempotencyKey") idempotencyKey: String,
        @Param("heldEpoch") heldEpoch: Long,
        @Param("expectedStatus") expectedStatus: String,
        @Param("newLeaseUntil") newLeaseUntil: Long,
        @Param("nowMillis") nowMillis: Long,
    ): Int

    /** Compare-and-set on the status, valid only for the current epoch. */
    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
        """
        update SagaTransaction t
           set t.status = :newStatus,
               t.leaseUntil = :newLeaseUntil,
               t.updatedAt = :nowMillis
         where t.idempotencyKey = :idempotencyKey
           and t.executionEpoch = :heldEpoch
           and t.status = :expectedStatus
        """
    )
    fun transition(
        @Param("idempotencyKey") idempotencyKey: String,
        @Param("heldEpoch") heldEpoch: Long,
        @Param("expectedStatus") expectedStatus: String,
        @Param("newStatus") newStatus: String,
        @Param("newLeaseUntil") newLeaseUntil: Long,
        @Param("nowMillis") nowMillis: Long,
    ): Int


    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
        """
        update SagaTransaction t
           set t.leaseUntil = 0
         where t.idempotencyKey = :idempotencyKey
           and t.executionEpoch = :heldEpoch
        """
    )
    fun yieldLease(
        @Param("idempotencyKey") idempotencyKey: String,
        @Param("heldEpoch") heldEpoch: Long,
    ): Int

    @Query(
        """
        select t from SagaTransaction t
         where t.status in ('IN_PROGRESS', 'COMPENSATING')
           and t.leaseUntil < :nowMillis
         order by t.updatedAt
        """
    )
    fun findStalled(@Param("nowMillis") nowMillis: Long, pageable: Pageable): List<SagaTransaction>
}
