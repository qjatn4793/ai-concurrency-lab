package com.lab.concurrency.scenario8

import org.springframework.stereotype.Component
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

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
 * In-memory stand-in for a Redis-style distributed lock (SET NX PX + TTL).
 *
 * Every successful acquisition issues the next fencing token for that key, even when the
 * previous holder's TTL has already expired. The lock does not stop an expired holder from
 * doing anything — that is exactly why storage must check the token.
 */
@Component
class DistributedLockService {

    private data class LockEntry(
        var owner: String,
        var expiresAtMillis: Long,
        var fencingToken: Long,
    )

    private val locks = ConcurrentHashMap<String, LockEntry>()
    private val tokenCounters = ConcurrentHashMap<String, AtomicLong>()

    fun tryAcquire(key: String, owner: String, ttlMillis: Long): FencingToken? {
        val now = System.currentTimeMillis()
        var issued: FencingToken? = null
        locks.compute(key) { _, current ->
            if (current == null || current.expiresAtMillis <= now) {
                val nextToken = tokenCounters.computeIfAbsent(key) { AtomicLong(0) }.incrementAndGet()
                val expiresAt = now + ttlMillis
                issued = FencingToken(key = key, owner = owner, value = nextToken, expiresAtMillis = expiresAt)
                LockEntry(owner = owner, expiresAtMillis = expiresAt, fencingToken = nextToken)
            } else {
                current
            }
        }
        return issued
    }

    fun release(key: String, owner: String) {
        val now = System.currentTimeMillis()
        locks.computeIfPresent(key) { _, current ->
            if (current.owner == owner && current.expiresAtMillis > now) null else current
        }
    }

    /**
     * Releases only the lease that [token] belongs to. A late release can therefore never free a
     * newer lease, even if the same owner name acquired the lock again in the meantime.
     */
    fun release(token: FencingToken) {
        locks.computeIfPresent(token.key) { _, current ->
            if (current.fencingToken == token.value) null else current
        }
    }

    fun isHeldBy(key: String, owner: String): Boolean {
        val current = locks[key] ?: return false
        return current.owner == owner && current.expiresAtMillis > System.currentTimeMillis()
    }

    fun isLocked(key: String): Boolean {
        val current = locks[key] ?: return false
        return current.expiresAtMillis > System.currentTimeMillis()
    }
}
