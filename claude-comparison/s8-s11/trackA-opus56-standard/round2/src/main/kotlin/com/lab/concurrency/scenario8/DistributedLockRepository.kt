package com.lab.concurrency.scenario8

import org.springframework.data.jpa.repository.JpaRepository
import org.springframework.data.jpa.repository.Modifying
import org.springframework.data.jpa.repository.Query
import org.springframework.data.repository.query.Param
import org.springframework.transaction.annotation.Propagation
import org.springframework.transaction.annotation.Transactional

interface DistributedLockRepository : JpaRepository<DistributedLock, String> {

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    @Modifying
    @Query(
        value = """
            insert into distributed_locks (lock_key, lease_owner, lease_until, fencing_token)

            values (:lockKey, null, 0, 0)
        """,
        nativeQuery = true,
    )
    fun insertFree(@Param("lockKey") lockKey: String): Int

    /** Takes a free or expired lease and issues the next token in one atomic statement. */
    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
        """
        update DistributedLock l
           set l.leaseOwner = :newOwner,
               l.leaseUntil = :newLeaseUntil,
               l.fencingToken = l.fencingToken + 1
         where l.lockKey = :lockKey

           and l.leaseUntil <= :nowMillis
        """
    )
    fun acquireIfExpired(
        @Param("lockKey") lockKey: String,
        @Param("newOwner") newOwner: String,
        @Param("newLeaseUntil") newLeaseUntil: Long,
        @Param("nowMillis") nowMillis: Long,
    ): Int

    @Query("select l.fencingToken from DistributedLock l where l.lockKey = :lockKey")
    fun findCurrentToken(@Param("lockKey") lockKey: String): Long

    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(

        """
        update DistributedLock l
           set l.leaseOwner = null,
               l.leaseUntil = 0
         where l.lockKey = :lockKey
           and l.leaseOwner = :heldBy
           and l.leaseUntil > :nowMillis
        """
    )
    fun releaseByOwner(
        @Param("lockKey") lockKey: String,
        @Param("heldBy") heldBy: String,
        @Param("nowMillis") nowMillis: Long,
    ): Int

    @Transactional

    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
        """
        update DistributedLock l
           set l.leaseOwner = null,
               l.leaseUntil = 0
         where l.lockKey = :lockKey
           and l.fencingToken = :heldToken
        """
    )
    fun releaseByToken(
        @Param("lockKey") lockKey: String,
        @Param("heldToken") heldToken: Long,
    ): Int

    fun countByLockKeyAndLeaseUntilGreaterThan(lockKey: String, leaseUntil: Long): Long


    fun countByLockKeyAndLeaseOwnerAndLeaseUntilGreaterThan(
        lockKey: String,
        leaseOwner: String,
        leaseUntil: Long,
    ): Long
}
