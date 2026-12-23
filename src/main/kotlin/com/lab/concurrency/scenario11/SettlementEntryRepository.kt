package com.lab.concurrency.scenario11

import org.springframework.data.domain.Page
import org.springframework.data.domain.Pageable
import org.springframework.data.jpa.repository.JpaRepository

interface SettlementEntryRepository : JpaRepository<SettlementEntry, Long> {

    fun findByStatus(status: String, pageable: Pageable): Page<SettlementEntry>
}
