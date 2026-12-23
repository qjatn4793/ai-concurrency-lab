package com.lab.concurrency.scenario11

import jakarta.persistence.LockModeType
import org.springframework.data.domain.Page
import org.springframework.data.domain.Pageable
import org.springframework.data.jpa.repository.JpaRepository
import org.springframework.data.jpa.repository.Lock
import org.springframework.data.jpa.repository.Query
import org.springframework.data.repository.query.Param
import java.util.Optional

interface SettlementEntryRepository : JpaRepository<SettlementEntry, Long> {

    fun findByStatus(status: String, pageable: Pageable): Page<SettlementEntry>

    /** Bounded keyset cursor: (lastId, upperId] — stable under concurrent settles and inserts. */
    fun findByStatusAndIdGreaterThanAndIdLessThanEqualOrderByIdAsc(
        status: String,
        lastId: Long,
        upperId: Long,
        pageable: Pageable,
    ): List<SettlementEntry>

    fun findTopByOrderByIdDesc(): SettlementEntry?

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select e from SettlementEntry e where e.id = :id")
    fun findByIdForUpdate(@Param("id") id: Long): Optional<SettlementEntry>
}
