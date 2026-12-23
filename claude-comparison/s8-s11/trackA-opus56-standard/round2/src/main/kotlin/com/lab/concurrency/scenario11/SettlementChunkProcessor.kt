package com.lab.concurrency.scenario11

import com.lab.concurrency.support.isTransientFailure
import org.springframework.stereotype.Service
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.transaction.TransactionDefinition
import org.springframework.transaction.support.TransactionTemplate
import java.util.concurrent.ThreadLocalRandom

/**
 * [failedEntryIds] are terminal data errors. [deferredEntryIds] hit only transient errors and are
 * still PENDING.
 */
data class ChunkResult(
    val settledCount: Int,
    val failedEntryIds: Set<Long>,
    val deferredEntryIds: Set<Long>,
)

/**
 * Scenario 11 — settles a chunk of settlement entries.
 *
 * Every entry has its own transaction, so a poison pill rolls back only itself, wherever it sits
 * in the chunk, and account locks never accumulate across entries.
 */
@Service
class SettlementChunkProcessor(
    private val entryRepository: SettlementEntryRepository,
    private val accountRepository: SettlementAccountRepository,
    transactionManager: PlatformTransactionManager,
) {

    // A template rather than @Transactional: self-invocation would bypass the proxy.
    private val entryTransaction = TransactionTemplate(transactionManager).apply {
        propagationBehavior = TransactionDefinition.PROPAGATION_REQUIRES_NEW
    }

    /**
     * Settles every entry in [entryIds], each in its own transaction.
     * Returns the number of entries settled.
     */
    fun processChunk(entryIds: List<Long>): Int = processEntries(entryIds).settledCount

    /** Same as [processChunk], but also reports failed and deferred entries. */
    fun processEntries(entryIds: List<Long>): ChunkResult {
        var settled = 0
        val failedIds = mutableSetOf<Long>()
        val deferredIds = mutableSetOf<Long>()
        for (entryId in entryIds) {
            try {
                if (settleWithRetry(entryId)) settled++
            } catch (e: RuntimeException) {
                if (e.isTransientFailure()) {
                    // The entry itself is healthy: never turn it into a terminal failure.
                    deferredIds.add(entryId)
                } else {
                    recordPermanentFailure(entryId, e, failedIds, deferredIds)
                }
            }
        }
        return ChunkResult(settledCount = settled, failedEntryIds = failedIds, deferredEntryIds = deferredIds)
    }

    private fun recordPermanentFailure(
        entryId: Long,
        cause: RuntimeException,
        failedIds: MutableSet<Long>,
        deferredIds: MutableSet<Long>,
    ) {
        val reason = (cause.message ?: cause.javaClass.simpleName).take(MAX_REASON_LENGTH)
        try {
            if (entryRepository.markFailed(entryId, reason) == 1) failedIds.add(entryId)
        } catch (e: RuntimeException) {
            if (!e.isTransientFailure()) throw e
            deferredIds.add(entryId)
        }
    }

    /** Retries transient errors with jittered back-off; permanent errors propagate immediately. */
    private fun settleWithRetry(entryId: Long): Boolean {
        var attempt = 1
        while (true) {
            try {
                return settle(entryId)
            } catch (e: RuntimeException) {
                if (attempt >= MAX_ATTEMPTS || !e.isTransientFailure()) throw e
                val backoff = RETRY_BACKOFF_MILLIS * attempt
                Thread.sleep(ThreadLocalRandom.current().nextLong(backoff / 2, backoff + 1))
                attempt++
            }
        }
    }

    private fun settle(entryId: Long): Boolean {
        var settled = false
        entryTransaction.executeWithoutResult {
            // Locking the entry makes the PENDING check safe against overlapping batch runs and
            // against a retry whose previous commit did succeed.
            val entry = entryRepository.findByIdForUpdate(entryId).orElse(null)
            if (entry != null && entry.status == SettlementEntry.PENDING) {
                val accounts = lockAccountsInOrder(entry)
                accounts.getValue(entry.debitAccountId).balance -= entry.amount
                accounts.getValue(entry.creditAccountId).balance += entry.amount
                entry.status = SettlementEntry.SETTLED
                entryRepository.save(entry)
                settled = true
            }
        }
        return settled
    }

    /** Always locks the lower account id first, so A->B and B->A cannot deadlock. */
    private fun lockAccountsInOrder(entry: SettlementEntry): Map<Long, SettlementAccount> {
        val locked = mutableMapOf<Long, SettlementAccount>()
        val orderedIds = listOf(entry.debitAccountId, entry.creditAccountId).distinct().sorted()
        orderedIds.forEachIndexed { index, accountId ->
            // Simulates the fee/commission lookup that runs between the two row locks.
            if (index > 0) Thread.sleep(10)

            locked[accountId] = accountRepository.findByIdForUpdate(accountId).orElseThrow {
                val side = if (accountId == entry.debitAccountId) "Debit" else "Credit"
                NoSuchElementException("$side account not found: $accountId")
            }
        }
        return locked
    }

    companion object {
        private const val MAX_ATTEMPTS = 3
        private const val RETRY_BACKOFF_MILLIS = 50L
        private const val MAX_REASON_LENGTH = 255
    }
}
