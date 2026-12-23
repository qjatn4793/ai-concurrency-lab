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

    /** PENDING rows plus PROCESSING rows whose lease has expired (crashed relay recovery). */

    @Query(
        "select o from OutboxEvent o " +
            "where o.status = 'PENDING' or (o.status = 'PROCESSING' and o.leaseUntil < :now) " +
            "order by o.id"
    )
    fun findClaimable(@Param("now") now: Long, pageable: Pageable): List<OutboxEvent>

    /** Atomic claim (compare-and-set). Returns 1 only for the single relay that wins the row. */
    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
        "update OutboxEvent o " +
            "set o.status = 'PROCESSING', o.leaseOwner = :owner, o.leaseUntil = :leaseUntil " +
            "where o.id = :id and (o.status = 'PENDING' or (o.status = 'PROCESSING' and o.leaseUntil < :now))"
    )
    fun claim(

        @Param("id") id: Long,
        @Param("owner") owner: String,
        @Param("leaseUntil") leaseUntil: Long,
        @Param("now") now: Long,
    ): Int

    /** Marks a claimed row as published, only if this relay still owns the lease. */
    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
        "update OutboxEvent o " +
            "set o.status = 'PUBLISHED', o.publishedAt = :publishedAt, o.leaseOwner = null, o.leaseUntil = null " +
            "where o.id = :id and o.status = 'PROCESSING' and o.leaseOwner = :owner"
    )
    fun markPublished(
        @Param("id") id: Long,

        @Param("owner") owner: String,
        @Param("publishedAt") publishedAt: Long,
    ): Int
}
