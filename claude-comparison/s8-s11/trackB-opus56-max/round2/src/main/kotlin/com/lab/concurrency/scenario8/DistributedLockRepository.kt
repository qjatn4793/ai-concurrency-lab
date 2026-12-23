package com.lab.concurrency.scenario8

import jakarta.persistence.LockModeType
import org.springframework.data.jpa.repository.JpaRepository
import org.springframework.data.jpa.repository.Lock
import org.springframework.data.jpa.repository.Modifying
import org.springframework.data.jpa.repository.Query
import org.springframework.data.repository.query.Param
import org.springframework.transaction.annotation.Propagation
import org.springframework.transaction.annotation.Transactional

interface DistributedLockRepository : JpaRepository<DistributedLock, String> {

    /** Locks the row until the surrounding transaction ends. */
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select l from DistributedLock l where l.lockKey = :lockKey")

    fun findForUpdate(@Param("lockKey") lockKey: String): DistributedLock?

    /**
     * Creates a free lock. Plain INSERT, because save() would merge and could reset the token counter of
     * a row that another node has just created.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    @Modifying
    @Query(
        value = """
            insert into distributed_locks (lock_key, lock_owner, expires_at, fencing_token)
            values (:lockKey, '', 0, 0)
        """,
        nativeQuery = true,
    )
    fun insertFree(@Param("lockKey") lockKey: String): Int

}
