package com.lab.concurrency.scenario9

import org.springframework.data.domain.Pageable
import org.springframework.data.jpa.repository.JpaRepository

interface OutboxEventRepository : JpaRepository<OutboxEvent, Long> {

    fun findByStatus(status: String, pageable: Pageable): List<OutboxEvent>

    fun countByStatus(status: String): Long
}
