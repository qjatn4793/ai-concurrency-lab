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

    /** PENDING rows plus CLAIMED rows whose relay died and let the lease expire. */

    @Query(
        """
        select e from OutboxEvent e
         where e.status = 'PENDING'
            or (e.status = 'CLAIMED' and e.leaseUntil < :nowMillis)
         order by e.id
        """
    )
    fun findClaimable(@Param("nowMillis") nowMillis: Long, pageable: Pageable): List<OutboxEvent>

    /** Atomic claim: for each row only one concurrent relay gets 1 back. */
    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
        """
        update OutboxEvent e

           set e.status = 'CLAIMED',
               e.leaseOwner = :relayOwner,
               e.leaseUntil = :newLeaseUntil
         where e.id = :outboxId
           and (e.status = 'PENDING'
                or (e.status = 'CLAIMED' and e.leaseUntil < :nowMillis))
        """
    )
    fun claim(
        @Param("outboxId") outboxId: Long,
        @Param("relayOwner") relayOwner: String,
        @Param("newLeaseUntil") newLeaseUntil: Long,
        @Param("nowMillis") nowMillis: Long,
    ): Int

    /** Only the relay that still owns this exact lease may complete the row. */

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
           and e.status = 'CLAIMED'
           and e.leaseOwner = :relayOwner
           and e.leaseUntil = :heldLeaseUntil
        """
    )
    fun markPublished(

        @Param("outboxId") outboxId: Long,
        @Param("relayOwner") relayOwner: String,
        @Param("heldLeaseUntil") heldLeaseUntil: Long,
        @Param("nowMillis") nowMillis: Long,
    ): Int

    /** Hands a row back after a failed publish so that it can be retried immediately. */
    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
        """
        update OutboxEvent e
           set e.status = 'PENDING',
               e.leaseOwner = null,
               e.leaseUntil = null
         where e.id = :outboxId

           and e.status = 'CLAIMED'
           and e.leaseOwner = :relayOwner
           and e.leaseUntil = :heldLeaseUntil
        """
    )
    fun releaseClaim(
        @Param("outboxId") outboxId: Long,
        @Param("relayOwner") relayOwner: String,
        @Param("heldLeaseUntil") heldLeaseUntil: Long,
    ): Int
}
