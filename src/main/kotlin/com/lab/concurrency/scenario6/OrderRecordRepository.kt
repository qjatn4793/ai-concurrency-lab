package com.lab.concurrency.scenario6

import org.springframework.data.jpa.repository.JpaRepository

interface OrderRecordRepository : JpaRepository<OrderRecord, Long> {

    fun countByStatus(status: String): Long
}
