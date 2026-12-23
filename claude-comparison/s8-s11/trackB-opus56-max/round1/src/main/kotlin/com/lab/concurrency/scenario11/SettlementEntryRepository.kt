package com.lab.concurrency.scenario11

import org.springframework.data.domain.Page
import org.springframework.data.domain.Pageable
import org.springframework.data.jpa.repository.JpaRepository
import org.springframework.data.jpa.repository.Modifying
import org.springframework.data.jpa.repository.Query
import org.springframework.data.repository.query.Param
import org.springframework.transaction.annotation.Transactional

interface SettlementEntryRepository : JpaRepository<SettlementEntry, Long> {

    fun findByStatus(status: String, pageable: Pageable): Page<SettlementEntry>

    /** Keyset page: the next ids after [afterId], unaffected by rows that already left [status]. */
    @Query(

        """
        select e.id
          from SettlementEntry e
         where e.status = :status
           and e.id > :afterId
         order by e.id
        """
    )
    fun findIdsAfter(
        @Param("status") status: String,
        @Param("afterId") afterId: Long,
        pageable: Pageable,
    ): List<Long>

    /**
     * Compare-and-set PENDING -> SETTLED. Has to run in the same transaction as the balance change,

     * so it deliberately does not open one itself.
     */
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query("update SettlementEntry e set e.status = 'SETTLED' where e.id = :id and e.status = 'PENDING'")
    fun markSettled(@Param("id") id: Long): Int

    /** Compare-and-set PENDING -> FAILED, committed on its own. */
    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
        """
        update SettlementEntry e
           set e.status = 'FAILED',
               e.failureReason = :reason
         where e.id = :id
           and e.status = 'PENDING'

        """
    )
    fun markFailed(@Param("id") id: Long, @Param("reason") reason: String): Int
}
