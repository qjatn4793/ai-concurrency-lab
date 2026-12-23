package com.lab.concurrency.scenario9

import org.springframework.data.jpa.repository.JpaRepository
import org.springframework.data.jpa.repository.Modifying
import org.springframework.data.jpa.repository.Query
import org.springframework.data.repository.query.Param
import org.springframework.transaction.annotation.Propagation
import org.springframework.transaction.annotation.Transactional

interface ProjectedOrderRepository : JpaRepository<ProjectedOrder, String> {

    /**
     * Plain INSERT that fails on a duplicate key. save() would not do: with an assigned id it merges,
     * which can reset a row that another consumer has just created and advanced.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)

    @Modifying
    @Query(
        value = """
            insert into projected_orders (order_id, status, last_sequence, updated_at)
            values (:orderId, 'CREATED', 0, :updatedAt)
        """,
        nativeQuery = true,
    )
    fun insertCreated(
        @Param("orderId") orderId: String,
        @Param("updatedAt") updatedAt: Long,
    ): Int

    /** Returns 1 only when [newSequence] is newer than everything applied so far. */
    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)

    @Query(
        """
        update ProjectedOrder o
           set o.status = :newStatus,
               o.lastSequence = :newSequence,
               o.updatedAt = :updatedAt
         where o.orderId = :orderId
           and o.lastSequence < :newSequence
        """
    )
    fun applyIfNewer(
        @Param("orderId") orderId: String,
        @Param("newStatus") newStatus: String,
        @Param("newSequence") newSequence: Long,
        @Param("updatedAt") updatedAt: Long,
    ): Int

}
