package com.lab.concurrency.scenario11

import org.springframework.data.domain.Page
import org.springframework.data.domain.Pageable
import org.springframework.data.jpa.repository.JpaRepository
import org.springframework.data.jpa.repository.Query
import org.springframework.data.repository.query.Param

interface SettlementEntryRepository : JpaRepository<SettlementEntry, Long> {

    fun findByStatus(status: String, pageable: Pageable): Page<SettlementEntry>

    /**
     * Keyset pagination: the cursor is the last id already claimed, so rows that change status
     * or arrive concurrently can never shift the window and make a page skip rows.
     */
    @Query("select e from SettlementEntry e where e.status = :status and e.id > :lastId order by e.id asc")
    fun findPageAfter(
        @Param("status") status: String,
        @Param("lastId") lastId: Long,
        pageable: Pageable,
    ): List<SettlementEntry>
}
