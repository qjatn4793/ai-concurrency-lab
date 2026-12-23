package com.lab.concurrency.scenario8

import org.slf4j.LoggerFactory
import org.springframework.stereotype.Service
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.transaction.TransactionDefinition
import org.springframework.transaction.support.TransactionTemplate

class LockAcquisitionException(message: String) : RuntimeException(message)

class StaleFencingTokenException(message: String) : RuntimeException(message)

/**
 * Scenario 8 — document updates guarded by a distributed lock with TTL.
 *
 * The lock only reduces contention. Correctness comes from the fencing token checks that run in the
 * same transaction as the write.
 */
@Service
class FencedDocumentService(
    private val documentRepository: FencedDocumentRepository,
    private val lockService: DistributedLockService,
    transactionManager: PlatformTransactionManager,
) {

    private val log = LoggerFactory.getLogger(FencedDocumentService::class.java)

    // Commits on its own, so the write is durable before the lock is released.
    private val writeTransaction = TransactionTemplate(transactionManager).apply {
        propagationBehavior = TransactionDefinition.PROPAGATION_REQUIRES_NEW
    }

    /**
     * Acquires the distributed lock for [documentId], runs the (slow) update work and writes the result.
     * [workMillis] simulates a GC pause or slow downstream call while the worker holds the lock.
     *
     * Not transactional on purpose: the slow work must not hold a database connection.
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

            writeFenced(documentId, content, workerId, token)
            return token
        } finally {
            releaseQuietly(token)
        }
    }

    private fun writeFenced(documentId: Long, content: String, workerId: String, token: FencingToken) {
        writeTransaction.executeWithoutResult {
            // First: nobody has been issued a newer token, and nobody can be until this transaction ends.
            // Second: this token has not been used for a write yet.
            val accepted = lockService.isLatest(token) &&
                documentRepository.writeIfTokenIsNewer(documentId, content, workerId, token.value) == 1
            if (!accepted) {
                throw StaleFencingTokenException(
                    "Rejected write to ${token.key} by $workerId: fencing token ${token.value} is no longer valid"
                )
            }
        }
    }

    private fun releaseQuietly(token: FencingToken) {
        try {
            lockService.release(token)
        } catch (e: Exception) {
            // The TTL frees the lock anyway. This must not hide the result of the write.
            log.warn("Could not release {} (token {})", token.key, token.value, e)
        }
    }

    companion object {
        const val LOCK_TTL_MILLIS = 300L

        fun lockKey(documentId: Long): String = "document:$documentId"
    }
}
