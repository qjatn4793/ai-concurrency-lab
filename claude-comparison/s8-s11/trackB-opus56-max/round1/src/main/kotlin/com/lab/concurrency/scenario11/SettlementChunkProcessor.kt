package com.lab.concurrency.scenario11

import org.springframework.dao.DataAccessException
import org.springframework.dao.DataIntegrityViolationException
import org.springframework.dao.TransientDataAccessException
import org.springframework.stereotype.Service
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.transaction.TransactionDefinition
import org.springframework.transaction.TransactionException
import org.springframework.transaction.support.TransactionTemplate

data class ChunkResult(
    val settledCount: Int,
    val failedEntryIds: Set<Long>,
)


/**
 * Scenario 11 — settles a chunk of settlement entries, one transaction per entry.
 *
 * A failing entry therefore rolls back only itself, and no account lock is carried over from one
 * entry to the next.
 */
@Service
class SettlementChunkProcessor(
    private val entryRepository: SettlementEntryRepository,
    private val accountRepository: SettlementAccountRepository,
    transactionManager: PlatformTransactionManager,
) {

    private val entryTransaction = TransactionTemplate(transactionManager).apply {
        propagationBehavior = TransactionDefinition.PROPAGATION_REQUIRES_NEW
    }


    /**
     * Settles every entry in [entryIds], each in its own transaction.
     * Returns the number of entries settled.
     */
    fun processChunk(entryIds: List<Long>): Int = settleChunk(entryIds).settledCount

    /** Same as [processChunk], but also reports which entries were isolated as FAILED. */
    fun settleChunk(entryIds: List<Long>): ChunkResult {
        var settled = 0
        val failedIds = mutableSetOf<Long>()
        for (entryId in entryIds) {
            try {
                if (settleWithRetry(entryId)) settled++
            } catch (e: Exception) {
                if (!isPoison(e)) throw e

                // The entry's own transaction is already rolled back, so the row is PENDING again.
                if (entryRepository.markFailed(entryId, failureReason(e)) == 1) {
                    failedIds.add(entryId)
                }
            }
        }
        return ChunkResult(settledCount = settled, failedEntryIds = failedIds)
    }

    private fun settleWithRetry(entryId: Long): Boolean {
        repeat(MAX_ATTEMPTS - 1) { attempt ->
            try {
                return settleEntry(entryId)
            } catch (e: TransientDataAccessException) {
                Thread.sleep(RETRY_BACKOFF_MILLIS * (attempt + 1))
            }

        }
        return settleEntry(entryId)
    }

    /** Returns false when the entry is gone or another batch already took it out of PENDING. */
    private fun settleEntry(entryId: Long): Boolean {
        val entry = entryRepository.findById(entryId).orElse(null) ?: return false
        if (entry.status != SettlementEntry.PENDING) return false

        // Simulates the fee/commission lookup. It runs before any row lock is taken.
        Thread.sleep(10)

        val settled = entryTransaction.execute {
            // Status change and balance change commit together or not at all.
            if (entryRepository.markSettled(entryId) == 0) {
                false

            } else {
                moveBalance(entry)
                true
            }
        }
        return settled == true
    }

    private fun moveBalance(entry: SettlementEntry) {
        // Always lock in ascending account id, whatever the transfer direction is.
        val accounts = sortedSetOf(entry.debitAccountId, entry.creditAccountId)
            .associateWith { accountId -> lockAccount(accountId, entry) }

        accounts.getValue(entry.debitAccountId).balance -= entry.amount
        accounts.getValue(entry.creditAccountId).balance += entry.amount
    }


    private fun lockAccount(accountId: Long, entry: SettlementEntry): SettlementAccount =
        accountRepository.findByIdForUpdate(accountId).orElseThrow {
            val role = if (accountId == entry.debitAccountId) "Debit" else "Credit"
            NoSuchElementException("$role account not found: $accountId")
        }

    /**
     * Only problems caused by the entry itself may turn it into FAILED. Lock timeouts, lost
     * connections and interrupts abort the batch instead and leave the entry PENDING for the next run.
     */
    private fun isPoison(e: Exception): Boolean = when (e) {
        is DataIntegrityViolationException -> true
        is DataAccessException, is TransactionException, is InterruptedException -> false
        else -> true
    }


    private fun failureReason(e: Exception): String =
        (e.message ?: e.javaClass.simpleName).take(MAX_REASON_LENGTH)

    companion object {
        private const val MAX_ATTEMPTS = 3
        private const val RETRY_BACKOFF_MILLIS = 50L
        private const val MAX_REASON_LENGTH = 255
    }
}
