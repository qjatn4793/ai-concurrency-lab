package com.lab.concurrency.scenario11

import jakarta.persistence.LockModeType
import org.springframework.data.domain.Page
import org.springframework.data.domain.Pageable
import org.springframework.data.jpa.repository.JpaRepository
import org.springframework.data.jpa.repository.Lock
import org.springframework.data.jpa.repository.Modifying
import org.springframework.data.jpa.repository.Query
import org.springframework.data.repository.query.Param
import org.springframework.transaction.annotation.Propagation
import org.springframework.transaction.annotation.Transactional
import java.util.Optional

interface SettlementEntryRepository : JpaRepository<SettlementEntry, Long> {


    fun findByStatus(status: String, pageable: Pageable): Page<SettlementEntry>

    /** Keyset page: rows leaving the status cannot shift the rows after the cursor. */
    fun findByStatusAndIdGreaterThanOrderByIdAsc(
        status: String,
        id: Long,
        pageable: Pageable,
    ): List<SettlementEntry>

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select e from SettlementEntry e where e.id = :entryId")
    fun findByIdForUpdate(@Param("entryId") entryId: Long): Optional<SettlementEntry>

    /** Independent transaction: the settlement attempt itself has already been rolled back. */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    @Modifying(flushAutomatically = true, clearAutomatically = true)

    @Query(
        """
        update SettlementEntry e
           set e.status = 'FAILED',
               e.failureReason = :reason
         where e.id = :entryId
           and e.status = 'PENDING'
        """
    )
    fun markFailed(@Param("entryId") entryId: Long, @Param("reason") reason: String): Int
}
