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

    /** PENDING rows plus PROCESSING rows whose lease expired (by DB time), excluding exhausted rows. */

    @Query(
        "select o from OutboxEvent o " +
            "where o.attempts < :maxAttempts " +
            "and (o.status = 'PENDING' or (o.status = 'PROCESSING' and o.leaseUntil < :now)) " +
            "order by o.id"
    )
    fun findClaimable(
        @Param("now") now: Long,
        @Param("maxAttempts") maxAttempts: Int,
        pageable: Pageable,
    ): List<OutboxEvent>

    /** Atomic claim (CAS on claimVersion). Exactly one relay gets 1 for a given row version. */
    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(

        "update OutboxEvent o " +
            "set o.status = 'PROCESSING', o.leaseOwner = :owner, o.leaseUntil = :leaseUntil, " +
            "o.claimVersion = o.claimVersion + 1, o.attempts = o.attempts + 1 " +
            "where o.id = :id and o.claimVersion = :expectedVersion and o.attempts < :maxAttempts " +
            "and (o.status = 'PENDING' or (o.status = 'PROCESSING' and o.leaseUntil < :now))"
    )
    fun claim(
        @Param("id") id: Long,
        @Param("owner") owner: String,
        @Param("expectedVersion") expectedVersion: Long,
        @Param("leaseUntil") leaseUntil: Long,
        @Param("now") now: Long,
        @Param("maxAttempts") maxAttempts: Int,
    ): Int

    /** Fenced by claimVersion: a zombie relay holding an older lease cannot mark the row. */

    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
        "update OutboxEvent o " +
            "set o.status = 'PUBLISHED', o.publishedAt = :publishedAt, o.leaseOwner = null, o.leaseUntil = null " +
            "where o.id = :id and o.status = 'PROCESSING' and o.claimVersion = :claimVersion"
    )
    fun markPublished(
        @Param("id") id: Long,
        @Param("claimVersion") claimVersion: Long,
        @Param("publishedAt") publishedAt: Long,
    ): Int

    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(

        "update OutboxEvent o " +
            "set o.status = 'PENDING', o.leaseOwner = null, o.leaseUntil = null, o.lastError = :error " +
            "where o.id = :id and o.status = 'PROCESSING' and o.claimVersion = :claimVersion " +
            "and o.attempts < :maxAttempts"
    )
    fun releaseForRetry(
        @Param("id") id: Long,
        @Param("claimVersion") claimVersion: Long,
        @Param("error") error: String,
        @Param("maxAttempts") maxAttempts: Int,
    ): Int

    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
        "update OutboxEvent o " +

            "set o.status = 'DEAD', o.leaseOwner = null, o.leaseUntil = null, o.lastError = :error " +
            "where o.id = :id and o.status = 'PROCESSING' and o.claimVersion = :claimVersion " +
            "and o.attempts >= :maxAttempts"
    )
    fun markDead(
        @Param("id") id: Long,
        @Param("claimVersion") claimVersion: Long,
        @Param("error") error: String,
        @Param("maxAttempts") maxAttempts: Int,
    ): Int

    /** Rows whose relays kept dying mid-publish: stop retrying and park them for an operator. */
    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
        "update OutboxEvent o " +

            "set o.status = 'DEAD', o.leaseOwner = null, o.leaseUntil = null, " +
            "o.lastError = 'lease expired after max attempts' " +
            "where o.status = 'PROCESSING' and o.leaseUntil < :now and o.attempts >= :maxAttempts"
    )
    fun buryExhausted(
        @Param("now") now: Long,
        @Param("maxAttempts") maxAttempts: Int,
    ): Int
}
