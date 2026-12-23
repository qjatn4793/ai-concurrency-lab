package com.lab.concurrency.scenario8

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

    /**
     * Acquires the distributed lock for [documentId], runs the (slow) update work and writes the result.
     * [workMillis] simulates a GC pause or slow downstream call while the worker holds the lock.
     *
     * Deliberately not @Transactional: the write commits in its own short transaction before the
     * lock is released, and no DB connection is held during the slow work.
     */
    fun updateDocument(documentId: Long, content: String, workerId: String, workMillis: Long = 0): FencingToken {
        val lockKey = lockKey(documentId)
        val token = lockService.tryAcquire(lockKey, workerId, LOCK_TTL_MILLIS)
            ?: throw LockAcquisitionException("Could not acquire lock $lockKey for $workerId")


        try {
            requireDocumentExists(documentId)

            // Simulates a GC pause or slow downstream call while the lock TTL keeps ticking.
            if (workMillis > 0) Thread.sleep(workMillis)

            val updated = documentRepository.writeIfTokenIsNewer(
                documentId = documentId,
                newContent = content,
                newWriter = workerId,
                newToken = token.value,
            )
            if (updated == 0) {
                // Either the document was deleted meanwhile or a newer token has already written.
                requireDocumentExists(documentId)
                throw StaleFencingTokenException(

                    "Rejected stale write to document $documentId by $workerId with fencing token ${token.value}"
                )
            }
            return token
        } finally {
            lockService.release(token)
        }
    }

    private fun requireDocumentExists(documentId: Long) {
        if (!documentRepository.existsById(documentId)) {
            throw NoSuchElementException("Document not found: $documentId")
        }
    }

    companion object {

        const val LOCK_TTL_MILLIS = 300L

        fun lockKey(documentId: Long): String = "document:$documentId"
    }
}
