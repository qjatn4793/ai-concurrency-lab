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
     * Locks up to [batchSize] claimable rows and skips the ones another relay is claiming right now, so
     * concurrent relays get disjoint batches without waiting for each other. Has to run inside the
     * transaction that sets the lease.
     *
     * - Claimable means PENDING, or PROCESSING with a lease that ran out because its relay died.
     * - Only the earliest unpublished event of an order qualifies. Otherwise two relays could publish
     *   CANCELLED before PAID, and the consumer would drop PAID together with its side effect.
     * - Native SQL on purpose: Hibernate 6.6 does not support SKIP LOCKED for H2, so the JPA lock hint
     *   would silently become a blocking FOR UPDATE.
     */
    @Query(
        value = """
            select o.id
              from outbox_events o
             where (o.status = 'PENDING'
                    or (o.status = 'PROCESSING' and (o.lease_until is null or o.lease_until < :nowMillis)))

               and not exists (
                    select 1
                      from outbox_events earlier
                     where earlier.aggregate_id = o.aggregate_id
                       and earlier.sequence_no < o.sequence_no
                       and earlier.status <> 'PUBLISHED'
               )
             order by o.id
             fetch first :batchSize rows only
               for update skip locked
        """,
        nativeQuery = true,
    )
    fun lockClaimableIds(
        @Param("nowMillis") nowMillis: Long,
        @Param("batchSize") batchSize: Int,
    ): List<Long>

    /** Succeeds only while the caller still holds the lease it claimed the row with. */
    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
        """
        update OutboxEvent o
           set o.status = 'PUBLISHED',
               o.publishedAt = :publishedAt
         where o.id = :id
           and o.status = 'PROCESSING'
           and o.leaseOwner = :relayId
           and o.leaseUntil = :leaseUntil
        """
    )

    fun markPublished(
        @Param("id") id: Long,
        @Param("relayId") relayId: String,
        @Param("leaseUntil") leaseUntil: Long,
        @Param("publishedAt") publishedAt: Long,
    ): Int
}
