package com.lab.concurrency.scenario3

import org.springframework.data.jpa.repository.JpaRepository
import java.util.Optional

interface PointAccountRepository : JpaRepository<PointAccount, Long> {

    fun findByUserId(userId: Long): Optional<PointAccount>
}
