package com.lab.concurrency.scenario11

import jakarta.persistence.LockModeType
import org.springframework.data.jpa.repository.JpaRepository
import org.springframework.data.jpa.repository.Lock
import org.springframework.data.jpa.repository.Query
import org.springframework.data.repository.query.Param
import java.util.Optional

interface SettlementAccountRepository : JpaRepository<SettlementAccount, Long> {

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select a from SettlementAccount a where a.id = :id")
    fun findByIdForUpdate(@Param("id") id: Long): Optional<SettlementAccount>
}
