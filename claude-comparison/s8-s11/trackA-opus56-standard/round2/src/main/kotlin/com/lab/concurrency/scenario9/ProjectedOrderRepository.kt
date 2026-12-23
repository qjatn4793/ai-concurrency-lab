package com.lab.concurrency.scenario9

import org.springframework.data.jpa.repository.JpaRepository
import org.springframework.data.jpa.repository.Modifying
import org.springframework.data.jpa.repository.Query
import org.springframework.data.repository.query.Param
import org.springframework.transaction.annotation.Propagation
import org.springframework.transaction.annotation.Transactional

interface ProjectedOrderRepository : JpaRepository<ProjectedOrder, String> {

    /**
     * Plain INSERT. save() would merge and could reset a row that another consumer has just
     * created and advanced. Runs in its own transaction so a duplicate key stays contained.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)

    @Modifying
    @Query(
        value = """
            insert into projected_orders (order_id, status, last_sequence, updated_at)
            values (:orderId, 'CREATED', 0, :nowMillis)
        """,
        nativeQuery = true,
    )
    fun insertCreated(
        @Param("orderId") orderId: String,
        @Param("nowMillis") nowMillis: Long,
    ): Int

    /**
     * Moves the projection forward only. Returns 0 for duplicate or late events, and for any
     * event after CANCELLED, which is terminal whatever sequence the producer assigned.

     */
    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
        """
        update ProjectedOrder o
           set o.status = :newStatus,
               o.lastSequence = :newSequence,
               o.updatedAt = :nowMillis
         where o.orderId = :orderId
           and o.lastSequence < :newSequence
           and o.status <> 'CANCELLED'
        """
    )
    fun advanceIfNewer(
        @Param("orderId") orderId: String,

        @Param("newStatus") newStatus: String,
        @Param("newSequence") newSequence: Long,
        @Param("nowMillis") nowMillis: Long,
    ): Int
}
