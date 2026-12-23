package com.lab.concurrency.scenario8

import org.springframework.stereotype.Service

class LockAcquisitionException(message: String) : RuntimeException(message)

class StaleFencingTokenException(message: String) : RuntimeException(message)

/**
 * Scenario 8 — document updates guarded by a distributed lock with TTL and a fencing token
 * enforced at the storage boundary.
 */
@Service
class FencedDocumentService(
    private val documentRepository: FencedDocumentRepository,
    private val lockService: DistributedLockService,
) {

    /**
     * No long-running transaction is held across the slow work: the lock TTL can expire while this
     * worker is paused, and the only thing that prevents a stale write is the monotonic fencing token.
     */
    fun updateDocument(documentId: Long, content: String, workerId: String, workMillis: Long = 0): FencingToken {
        val lockKey = lockKey(documentId)
        val token = lockService.tryAcquire(lockKey, workerId, LOCK_TTL_MILLIS)
            ?: throw LockAcquisitionException("Could not acquire lock $lockKey for $workerId")

        try {
            documentRepository.findById(documentId)
                .orElseThrow { NoSuchElementException("Document not found: $documentId") }

            // Simulates a GC pause or slow downstream call while the lock TTL keeps ticking.
            if (workMillis > 0) Thread.sleep(workMillis)

            // Fencing check at the storage boundary: only the newest token may write.
            val updated = documentRepository.updateIfNewerToken(documentId, content, workerId, token.value)
            if (updated == 0) {
                val current = documentRepository.findById(documentId).orElseThrow()
                throw StaleFencingTokenException(
                    "Stale fencing token ${token.value} from $workerId rejected: document $documentId " +
                        "was already written with fencing token ${current.fencingToken}"
                )
            }
            return token
        } finally {
            lockService.release(lockKey, workerId)
        }
    }

    companion object {
        const val LOCK_TTL_MILLIS = 300L

        fun lockKey(documentId: Long): String = "document:$documentId"
    }
}
