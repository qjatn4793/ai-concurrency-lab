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
 */
data class FencingToken(
    val key: String,
    val owner: String,

    val value: Long,
    val expiresAtMillis: Long,
)

/**
 * Distributed lock with a TTL, kept in one database row per key.
 *
 * - Acquiring the lock and issuing the next fencing token is one transaction on that row. Tokens of a
 *   key therefore keep increasing across nodes, restarts and expired leases, and no clock is involved.
 * - The TTL only decides when the next owner may try. It is measured with the database clock, so nodes
 *   with skewed clocks agree on it.
 *
 * The lock does not stop an expired holder from doing anything — that is exactly why storage must
 * check the token.
 */
@Component

class DistributedLockService(
    private val lockRepository: DistributedLockRepository,
    private val clock: DatabaseClock,
    transactionManager: PlatformTransactionManager,
) {

    // Other nodes have to see lock changes right away, whatever transaction the caller is in.
    private val lockTransaction = TransactionTemplate(transactionManager).apply {
        propagationBehavior = TransactionDefinition.PROPAGATION_REQUIRES_NEW
    }

    fun tryAcquire(key: String, owner: String, ttlMillis: Long): FencingToken? {
        ensureLockRow(key)
        return lockTransaction.execute {
            val lock = checkNotNull(lockRepository.findForUpdate(key)) { "Lock row disappeared: $key" }
            // Read after the row lock, so time spent waiting for it does not shorten the new lease.

            val now = clock.nowMillis()
            if (lock.expiresAt > now) {
                null
            } else {
                lock.owner = owner
                lock.expiresAt = now + ttlMillis
                lock.fencingToken += 1
                FencingToken(
                    key = key,
                    owner = owner,
                    value = lock.fencingToken,
                    expiresAtMillis = lock.expiresAt,
                )
            }
        }
    }


    fun release(key: String, owner: String) {
        lockTransaction.executeWithoutResult {
            val lock = lockRepository.findForUpdate(key) ?: return@executeWithoutResult
            if (lock.owner == owner && lock.expiresAt > clock.nowMillis()) {
                lock.expiresAt = 0
            }
        }
    }

    /**
     * Releases only the lease that [token] belongs to. A late release can therefore never free a
     * newer lease, even if the same owner name acquired the lock again in the meantime.
     */
    fun release(token: FencingToken) {
        lockTransaction.executeWithoutResult {

            val lock = lockRepository.findForUpdate(token.key) ?: return@executeWithoutResult
            if (lock.fencingToken == token.value) {
                lock.expiresAt = 0
            }
        }
    }

    fun isHeldBy(key: String, owner: String): Boolean {
        val lock = lockRepository.findById(key).orElse(null) ?: return false
        return lock.owner == owner && lock.expiresAt > clock.nowMillis()
    }

    fun isLocked(key: String): Boolean {
        val lock = lockRepository.findById(key).orElse(null) ?: return false
        return lock.expiresAt > clock.nowMillis()
    }


    /**
     * True while no newer token has been issued for the same key. Has to be called inside a transaction:
     * the lock row stays locked until it ends, so no newer token can be issued before the caller commits.
     */
    fun isLatest(token: FencingToken): Boolean =
        lockRepository.findForUpdate(token.key)?.fencingToken == token.value

    private fun ensureLockRow(key: String) {
        if (lockRepository.existsById(key)) return
        try {
            lockRepository.insertFree(key)
        } catch (e: DataIntegrityViolationException) {
            // Fine if another node created the row first; anything else is a real error.
            if (!lockRepository.existsById(key)) throw e
        }

    }
}
