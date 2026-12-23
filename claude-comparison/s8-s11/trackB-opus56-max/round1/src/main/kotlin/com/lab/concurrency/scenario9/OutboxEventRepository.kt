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

    /** Rows nobody owns: PENDING, or IN_FLIGHT with a lease that ran out because its relay died. */

    @Query(
        """
        select o
          from OutboxEvent o
         where o.status = 'PENDING'
            or (o.status = 'IN_FLIGHT' and o.leaseUntil < :nowMillis)
         order by o.id
        """
    )
    fun findClaimable(@Param("nowMillis") nowMillis: Long, pageable: Pageable): List<OutboxEvent>

    /**
     * Compare-and-set claim: one relay gets 1 for a row, every other relay gets 0.
     * The claim is committed when this method returns.
     */
    @Transactional

    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
        """
        update OutboxEvent o
           set o.status = 'IN_FLIGHT',
               o.leaseOwner = :relayId,
               o.leaseUntil = :leaseUntil
         where o.id = :id
           and (o.status = 'PENDING'
                or (o.status = 'IN_FLIGHT' and o.leaseUntil < :nowMillis))
        """
    )
    fun claim(
        @Param("id") id: Long,
        @Param("relayId") relayId: String,
        @Param("nowMillis") nowMillis: Long,

        @Param("leaseUntil") leaseUntil: Long,
    ): Int

    /** Succeeds only while the caller still holds the lease it claimed the row with. */
    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
        """
        update OutboxEvent o
           set o.status = 'PUBLISHED',
               o.publishedAt = :publishedAt
         where o.id = :id
           and o.status = 'IN_FLIGHT'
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
