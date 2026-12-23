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
     * Atomic claim: only one relay can flip a PENDING row to PROCESSING.
     * Returns 1 for the winner and 0 for every other relay that raced on the same row.
     */
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Transactional
    @Query(
        "update OutboxEvent e set e.status = 'PROCESSING', e.leaseOwner = :owner, e.leaseUntil = :leaseUntil " +
            "where e.id = :id and e.status = 'PENDING'"
    )
    fun claim(@Param("id") id: Long, @Param("owner") owner: String, @Param("leaseUntil") leaseUntil: Long): Int
}
