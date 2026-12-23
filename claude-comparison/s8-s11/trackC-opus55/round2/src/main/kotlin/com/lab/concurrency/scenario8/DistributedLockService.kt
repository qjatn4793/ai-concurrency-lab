package com.lab.concurrency.scenario8

import org.springframework.stereotype.Component
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong

/**
 * Lease returned by [DistributedLockService.tryAcquire].
 * [value] is the monotonically increasing fencing token for the lock [key].
 * [expiresAtMillis] is informational only — clients must never decide "I still hold the lock"
 * from their own clock; storage decides by comparing tokens.
 */
data class FencingToken(
    val key: String,
    val owner: String,

    val value: Long,
    val expiresAtMillis: Long,
)

/**
 * In-memory stand-in for a Redis-style distributed lock (SET NX PX + TTL).
 *
 * - Token monotonicity comes from one linearizable counter per key (in production: a persisted
 *   Redis INCR / etcd revision / DB sequence), never from time.
 * - TTL is measured only by the lock authority with a monotonic clock (nanoTime), so wall-clock
 *   jumps neither extend nor shorten leases.
 * - The lock does not stop an expired holder from doing anything — storage must check the token.
 *   If the counter is ever reset, storage rejects every write (fail-closed), it never accepts a stale one.
 */
@Component
class DistributedLockService {


    private data class LockEntry(
        val owner: String,
        val expiresAtNanos: Long,
        val fencingToken: Long,
    )

    private val locks = ConcurrentHashMap<String, LockEntry>()
    private val tokenCounters = ConcurrentHashMap<String, AtomicLong>()

    fun tryAcquire(key: String, owner: String, ttlMillis: Long): FencingToken? {
        require(ttlMillis > 0) { "ttlMillis must be positive" }
        var issued: FencingToken? = null
        locks.compute(key) { _, current ->
            val nowNanos = System.nanoTime()
            if (current == null || current.expiresAtNanos - nowNanos <= 0) {

                val nextToken = tokenCounters.computeIfAbsent(key) { AtomicLong(0) }.incrementAndGet()
                issued = FencingToken(
                    key = key,
                    owner = owner,
                    value = nextToken,
                    expiresAtMillis = System.currentTimeMillis() + ttlMillis,
                )
                LockEntry(
                    owner = owner,
                    expiresAtNanos = nowNanos + TimeUnit.MILLISECONDS.toNanos(ttlMillis),
                    fencingToken = nextToken,
                )
            } else {
                current
            }
        }

        return issued
    }

    fun release(key: String, owner: String) {
        locks.computeIfPresent(key) { _, current ->
            if (current.owner == owner && isAlive(current)) null else current
        }
    }

    /** Releases exactly the lease identified by [token]; a stale holder can never free a newer lease. */
    fun release(token: FencingToken) {
        locks.computeIfPresent(token.key) { _, current ->
            if (current.fencingToken == token.value) null else current
        }
    }


    fun isHeldBy(key: String, owner: String): Boolean {
        val current = locks[key] ?: return false
        return current.owner == owner && isAlive(current)
    }

    fun isLocked(key: String): Boolean {
        val current = locks[key] ?: return false
        return isAlive(current)
    }

    private fun isAlive(entry: LockEntry): Boolean = entry.expiresAtNanos - System.nanoTime() > 0
}
