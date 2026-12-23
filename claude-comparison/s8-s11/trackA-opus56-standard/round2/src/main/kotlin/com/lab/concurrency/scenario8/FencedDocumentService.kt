package com.lab.concurrency.scenario8

import org.slf4j.LoggerFactory
import org.springframework.stereotype.Service

class LockAcquisitionException(message: String) : RuntimeException(message)

class StaleFencingTokenException(message: String) : RuntimeException(message)

/**
 * Scenario 8 — document updates guarded by a distributed lock with TTL.
 *
 * The lock only reduces contention. Correctness comes from the fencing token check that the
 * storage performs atomically with the write.
 */
@Service

class FencedDocumentService(
    private val documentRepository: FencedDocumentRepository,
    private val lockService: DistributedLockService,
) {

    private val log = LoggerFactory.getLogger(FencedDocumentService::class.java)

    /**
     * Acquires the distributed lock for [documentId], runs the (slow) update work and writes the result.
     * [workMillis] simulates a GC pause or slow downstream call while the worker holds the lock.
     *
     * Deliberately not @Transactional: every storage call commits on its own before the lock is
     * released, and no DB connection is held during the slow work.
     */
    fun updateDocument(documentId: Long, content: String, workerId: String, workMillis: Long = 0): FencingToken {
        val lockKey = lockKey(documentId)

        val token = lockService.tryAcquire(lockKey, workerId, LOCK_TTL_MILLIS)
            ?: throw LockAcquisitionException("Could not acquire lock $lockKey for $workerId")

        try {
            if (documentRepository.registerToken(documentId, token.value) == 0) {
                rejectWrite(documentId, token)
            }

            // Simulates a GC pause or slow downstream call while the lock TTL keeps ticking.
            if (workMillis > 0) Thread.sleep(workMillis)

            if (documentRepository.writeWithToken(documentId, content, workerId, token.value) == 0) {
                rejectWrite(documentId, token)
            }
            return token
        } finally {

            releaseQuietly(token)
        }
    }

    private fun rejectWrite(documentId: Long, token: FencingToken): Nothing {
        if (!documentRepository.existsById(documentId)) {
            throw NoSuchElementException("Document not found: $documentId")
        }
        throw StaleFencingTokenException(
            "Rejected stale write to document $documentId by ${token.owner} with fencing token ${token.value}"
        )
    }

    /** A failed release must not turn a committed write into an error; the TTL frees the lock. */
    private fun releaseQuietly(token: FencingToken) {
        try {

            lockService.release(token)
        } catch (e: RuntimeException) {
            log.warn("Could not release {}; it will expire by TTL", token.key, e)
        }
    }

    companion object {
        const val LOCK_TTL_MILLIS = 300L

        fun lockKey(documentId: Long): String = "document:$documentId"
    }
}
