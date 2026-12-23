package com.lab.concurrency.scenario9

import org.springframework.data.domain.Pageable
import org.springframework.data.jpa.repository.JpaRepository
import org.springframework.data.jpa.repository.Modifying
import org.springframework.data.jpa.repository.Query
import org.springframework.data.repository.query.Param
import org.springframework.transaction.annotation.Transactional

interface OutboxEventRepository : JpaRepository<OutboxEvent, Long> {

    fun findByStatus(status: String, pageable: Pageable): List<OutboxEvent>

    fun countByStatus(status: String): Long

    /**

     * Locks new rows plus rows whose lease expired, skipping rows that another relay is claiming
     * right now. Must run inside the transaction that marks the returned rows as PROCESSING.
     */
    @Query(
        value = """
            select *
              from outbox_events
             where status = 'PENDING'
                or (status = 'PROCESSING' and lease_until < :nowMillis)
             order by id
             limit :batchSize
               for update skip locked
        """,
        nativeQuery = true,
    )
    fun lockClaimable(

        @Param("nowMillis") nowMillis: Long,
        @Param("batchSize") batchSize: Int,
    ): List<OutboxEvent>

    /** Returns 0 when another relay has reclaimed the row. */
    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
        """
        update OutboxEvent e
           set e.leaseUntil = :newLeaseUntil
         where e.id = :outboxId
           and e.status = 'PROCESSING'
           and e.leaseOwner = :claimId
        """
    )

    fun extendLease(
        @Param("outboxId") outboxId: Long,
        @Param("claimId") claimId: String,
        @Param("newLeaseUntil") newLeaseUntil: Long,
    ): Int

    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
        """
        update OutboxEvent e
           set e.status = 'PUBLISHED',
               e.publishedAt = :nowMillis,
               e.leaseOwner = null,
               e.leaseUntil = null
         where e.id = :outboxId

           and e.status = 'PROCESSING'
           and e.leaseOwner = :claimId
        """
    )
    fun markPublished(
        @Param("outboxId") outboxId: Long,
        @Param("claimId") claimId: String,
        @Param("nowMillis") nowMillis: Long,
    ): Int
}
