package com.lab.concurrency.scenario8

import com.lab.concurrency.support.DatabaseClock
import org.springframework.dao.DataIntegrityViolationException
import org.springframework.stereotype.Component
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.transaction.TransactionDefinition
import org.springframework.transaction.support.TransactionTemplate

/**
 * Lease returned by [DistributedLockService.tryAcquire].
 * [value] is the monotonically increasing fencing token for the lock [key].
 * [expiresAtMillis] is on the database clock; never compare it with a node's own clock.
 */
data class FencingToken(
    val key: String,

    val owner: String,
    val value: Long,
    val expiresAtMillis: Long,
)

/**
 * Database-backed lease lock.
 *
 * Token monotonicity comes from an atomic increment of one persistent row, so it holds across
 * nodes, restarts and clock skew. The lock does not stop an expired holder from doing
 * anything — that is exactly why storage must check the token.
 */
@Component
class DistributedLockService(
    private val lockRepository: DistributedLockRepository,
    private val clock: DatabaseClock,

    transactionManager: PlatformTransactionManager,
) {

    // The lease must be visible to other nodes as soon as tryAcquire returns.
    private val leaseTransaction = TransactionTemplate(transactionManager).apply {
        propagationBehavior = TransactionDefinition.PROPAGATION_REQUIRES_NEW
    }

    fun tryAcquire(key: String, owner: String, ttlMillis: Long): FencingToken? {
        ensureRowExists(key)

        var issued: FencingToken? = null
        leaseTransaction.executeWithoutResult {
            val now = clock.nowMillis()
            val leaseUntil = now + ttlMillis
            if (lockRepository.acquireIfExpired(key, owner, leaseUntil, now) == 1) {

                // The row is still locked by this transaction, so this is the token just issued.
                issued = FencingToken(
                    key = key,
                    owner = owner,
                    value = lockRepository.findCurrentToken(key),
                    expiresAtMillis = leaseUntil,
                )
            }
        }
        return issued
    }

    fun release(key: String, owner: String) {
        lockRepository.releaseByOwner(key, owner, clock.nowMillis())
    }


    /** Releases exactly the lease identified by [token], never a later one of the same owner. */
    fun release(token: FencingToken) {
        lockRepository.releaseByToken(token.key, token.value)
    }

    fun isHeldBy(key: String, owner: String): Boolean =
        lockRepository.countByLockKeyAndLeaseOwnerAndLeaseUntilGreaterThan(key, owner, clock.nowMillis()) > 0

    fun isLocked(key: String): Boolean =
        lockRepository.countByLockKeyAndLeaseUntilGreaterThan(key, clock.nowMillis()) > 0

    private fun ensureRowExists(key: String) {
        if (lockRepository.existsById(key)) return
        try {
            lockRepository.insertFree(key)
        } catch (e: DataIntegrityViolationException) {

            // Losing the insert race is fine; any other integrity error is not.
            if (!lockRepository.existsById(key)) throw e
        }
    }
}
