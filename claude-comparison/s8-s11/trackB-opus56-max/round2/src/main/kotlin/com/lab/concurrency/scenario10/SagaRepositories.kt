package com.lab.concurrency.scenario10

import org.springframework.data.domain.Pageable
import org.springframework.data.jpa.repository.JpaRepository
import org.springframework.data.jpa.repository.Modifying
import org.springframework.data.jpa.repository.Query
import org.springframework.data.repository.query.Param
import org.springframework.transaction.annotation.Transactional

interface SagaStockRepository : JpaRepository<SagaStock, String> {

    /** Returns 0 when the SKU does not exist or has fewer than [quantity] units left. */
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
        """
        update SagaStock s
           set s.available = s.available - :quantity
         where s.sku = :sku
           and s.available >= :quantity
        """
    )
    fun decreaseIfAvailable(@Param("sku") sku: String, @Param("quantity") quantity: Int): Int

    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query("update SagaStock s set s.available = s.available + :quantity where s.sku = :sku")
    fun increase(@Param("sku") sku: String, @Param("quantity") quantity: Int): Int
}

interface StockMovementRepository : JpaRepository<StockMovement, Long> {

    fun findAllByIdempotencyKey(idempotencyKey: String): List<StockMovement>


    fun findByIdempotencyKeyAndSkuAndMovementType(
        idempotencyKey: String,
        sku: String,
        movementType: String,
    ): StockMovement?
}

interface SagaPaymentRepository : JpaRepository<SagaPayment, Long> {

    fun findAllByIdempotencyKey(idempotencyKey: String): List<SagaPayment>

    fun existsByIdempotencyKey(idempotencyKey: String): Boolean

    /** Compare-and-set: returns 1 only for the caller that actually performs the change. */
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
        """
        update SagaPayment p
           set p.status = :newStatus
         where p.idempotencyKey = :idempotencyKey
           and p.status = :expectedStatus
        """
    )
    fun changeStatus(
        @Param("idempotencyKey") idempotencyKey: String,
        @Param("expectedStatus") expectedStatus: String,
        @Param("newStatus") newStatus: String,
    ): Int
}

interface PaymentLedgerRepository : JpaRepository<PaymentLedger, Long> {


    fun findAllByIdempotencyKey(idempotencyKey: String): List<PaymentLedger>
}

interface PointsAccountRepository : JpaRepository<PointsAccount, Long> {

    /** Atomic balance change. Returns 0 when the account does not exist. */
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query("update PointsAccount a set a.balance = a.balance + :delta where a.userId = :userId")
    fun addBalance(@Param("userId") userId: Long, @Param("delta") delta: Long): Int

    /** Plain INSERT that fails on a duplicate key; save() would merge and overwrite the balance. */
    @Modifying
    @Query(
        value = "insert into saga_points_accounts (user_id, balance) values (:userId, :balance)",
        nativeQuery = true,
    )
    fun insertAccount(@Param("userId") userId: Long, @Param("balance") balance: Long): Int
}

interface PointsLedgerRepository : JpaRepository<PointsLedger, Long> {

    fun findAllByIdempotencyKey(idempotencyKey: String): List<PointsLedger>

    fun findByIdempotencyKeyAndEntryType(idempotencyKey: String, entryType: String): PointsLedger?
}

interface SagaTransactionRepository : JpaRepository<SagaTransaction, String> {

    /**
     * Claims the Idempotency-Key. The primary key lets exactly one INSERT through; every other caller
     * gets a DataIntegrityViolationException. save() would not do: with an assigned id it merges,
     * which can overwrite a saga that is already running or finished.

     */
    @Transactional
    @Modifying
    @Query(
        value = """
            insert into saga_transactions (idempotency_key, order_id, amount, status, updated_at)
            values (:idempotencyKey, :orderId, :amount, 'IN_PROGRESS', :updatedAt)
        """,
        nativeQuery = true,
    )
    fun insertInProgress(
        @Param("idempotencyKey") idempotencyKey: String,
        @Param("orderId") orderId: String,
        @Param("amount") amount: Long,
        @Param("updatedAt") updatedAt: Long,
    ): Int

    /**
     * Refreshes the heartbeat if the saga is still in [phase]. Runs inside a step's transaction and keeps
     * the saga row locked until that transaction ends.
     */
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
        """
        update SagaTransaction t
           set t.updatedAt = :nowMillis
         where t.idempotencyKey = :idempotencyKey
           and t.status = :phase
        """
    )
    fun heartbeat(
        @Param("idempotencyKey") idempotencyKey: String,

        @Param("phase") phase: String,
        @Param("nowMillis") nowMillis: Long,
    ): Int

    /** Compare-and-set on the saga status. Returns 0 when the saga is not in [expectedStatus]. */
    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
        """
        update SagaTransaction t
           set t.status = :newStatus,
               t.updatedAt = :updatedAt
         where t.idempotencyKey = :idempotencyKey
           and t.status = :expectedStatus
        """
    )
    fun transition(
        @Param("idempotencyKey") idempotencyKey: String,
        @Param("expectedStatus") expectedStatus: String,
        @Param("newStatus") newStatus: String,
        @Param("updatedAt") updatedAt: Long,
    ): Int

    /** Takes over a saga whose heartbeat stopped. One caller gets 1 per expired heartbeat. */
    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
        """
        update SagaTransaction t
           set t.updatedAt = :nowMillis
         where t.idempotencyKey = :idempotencyKey
           and t.status = :phase

           and t.updatedAt <= :idleSince
        """
    )
    fun takeOver(
        @Param("idempotencyKey") idempotencyKey: String,
        @Param("phase") phase: String,
        @Param("idleSince") idleSince: Long,
        @Param("nowMillis") nowMillis: Long,
    ): Int

    /** Unfinished sagas without a heartbeat since [idleSince], oldest first. */
    @Query(
        """
        select t
          from SagaTransaction t
         where t.status in ('IN_PROGRESS', 'COMPENSATING')
           and t.updatedAt <= :idleSince
         order by t.updatedAt
        """
    )
    fun findIdle(@Param("idleSince") idleSince: Long, pageable: Pageable): List<SagaTransaction>
}
