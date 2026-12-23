package com.lab.concurrency.scenario8

import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional

class LockAcquisitionException(message: String) : RuntimeException(message)

class StaleFencingTokenException(message: String) : RuntimeException(message)

/**
 * Scenario 8 — document updates guarded by a distributed lock with TTL.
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
    @Transactional
    fun updateDocument(documentId: Long, content: String, workerId: String, workMillis: Long = 0): FencingToken {
        val lockKey = lockKey(documentId)
        val token = lockService.tryAcquire(lockKey, workerId, LOCK_TTL_MILLIS)
            ?: throw LockAcquisitionException("Could not acquire lock $lockKey for $workerId")

        try {
            val document = documentRepository.findById(documentId)
                .orElseThrow { NoSuchElementException("Document not found: $documentId") }

            // Simulates a GC pause or slow downstream call while the lock TTL keeps ticking.
            if (workMillis > 0) Thread.sleep(workMillis)

            document.content = content
            document.lastWriter = workerId
            documentRepository.save(document)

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
