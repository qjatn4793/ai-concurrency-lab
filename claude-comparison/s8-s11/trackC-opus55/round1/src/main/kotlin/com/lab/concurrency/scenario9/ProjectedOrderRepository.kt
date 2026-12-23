package com.lab.concurrency.scenario9

import jakarta.persistence.LockModeType
import org.springframework.data.jpa.repository.JpaRepository
import org.springframework.data.jpa.repository.Lock
import org.springframework.data.jpa.repository.Modifying
import org.springframework.data.jpa.repository.Query
import org.springframework.data.repository.query.Param
import org.springframework.transaction.annotation.Transactional
import java.util.Optional

interface ProjectedOrderRepository : JpaRepository<ProjectedOrder, String> {

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select p from ProjectedOrder p where p.orderId = :orderId")
    fun findByIdForUpdate(@Param("orderId") orderId: String): Optional<ProjectedOrder>


    /** Plain INSERT (never merge/overwrite). A concurrent duplicate fails with a constraint violation. */
    @Transactional
    @Modifying
    @Query(
        value = "insert into projected_orders (order_id, status, last_sequence, updated_at) " +
            "values (:orderId, :status, :lastSequence, :updatedAt)",
        nativeQuery = true,
    )
    fun insertInitial(
        @Param("orderId") orderId: String,
        @Param("status") status: String,
        @Param("lastSequence") lastSequence: Long,
        @Param("updatedAt") updatedAt: Long,
    ): Int
}
