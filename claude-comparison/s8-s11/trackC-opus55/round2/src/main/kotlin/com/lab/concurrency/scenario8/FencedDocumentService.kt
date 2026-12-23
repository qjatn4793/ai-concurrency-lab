package com.lab.concurrency.scenario8

import org.springframework.stereotype.Service

class LockAcquisitionException(message: String) : RuntimeException(message)

class StaleFencingTokenException(message: String) : RuntimeException(message)

/**
 * Scenario 8 — document updates guarded by a distributed lock with TTL.
 *
 * The lock only reduces contention; correctness is the fencing-token compare-and-set at the
 * storage boundary. The write commits before the lease is released.
 *
 * Same-token writes: exactly one write per token can be applied. A replay of the identical write
 * (lost response, client retry) is reported as success; a different write with the same token is

 * rejected as stale, so nothing is silently lost.
 */
@Service
class FencedDocumentService(
    private val documentRepository: FencedDocumentRepository,
    private val lockService: DistributedLockService,
) {

    /**
     * Acquires the distributed lock for [documentId], runs the (slow) update work and writes the result.
     * [workMillis] simulates a GC pause or slow downstream call while the worker holds the lock.
     */
    fun updateDocument(documentId: Long, content: String, workerId: String, workMillis: Long = 0): FencingToken {
        val lockKey = lockKey(documentId)
        val token = lockService.tryAcquire(lockKey, workerId, LOCK_TTL_MILLIS)
            ?: throw LockAcquisitionException("Could not acquire lock $lockKey for $workerId")


        try {
            if (!documentRepository.existsById(documentId)) {
                throw NoSuchElementException("Document not found: $documentId")
            }

            // Simulates a GC pause or slow downstream call while the lock TTL keeps ticking.
            if (workMillis > 0) Thread.sleep(workMillis)

            val updated = documentRepository.updateIfNewerFencingToken(
                id = documentId,
                content = content,
                writer = workerId,
                token = token.value,
            )
            if (updated == 0) {

                val current = documentRepository.findById(documentId)
                    .orElseThrow { NoSuchElementException("Document not found: $documentId") }
                val identicalReplay = current.fencingToken == token.value &&
                    current.content == content &&
                    current.lastWriter == workerId
                if (!identicalReplay) {
                    throw StaleFencingTokenException(
                        "Rejected write from $workerId to document $documentId: fencing token ${token.value} " +
                            "is not newer than stored token ${current.fencingToken}."
                    )
                }
            }
            return token
        } finally {
            lockService.release(token)
        }

    }

    companion object {
        const val LOCK_TTL_MILLIS = 300L

        fun lockKey(documentId: Long): String = "document:$documentId"
    }
}
