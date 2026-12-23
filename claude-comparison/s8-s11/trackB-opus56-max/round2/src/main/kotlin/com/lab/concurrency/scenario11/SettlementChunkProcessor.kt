package com.lab.concurrency.scenario11

import com.lab.concurrency.support.isInfrastructureFailure
import com.lab.concurrency.support.retryTransient
import org.slf4j.LoggerFactory
import org.springframework.dao.DataIntegrityViolationException
import org.springframework.dao.TransientDataAccessException
import org.springframework.stereotype.Service
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.transaction.TransactionDefinition
import org.springframework.transaction.support.TransactionTemplate

/** [deferredEntryIds] stay PENDING: nothing is wrong with them as far as we know. */
data class ChunkResult(
    val settledCount: Int,
    val failedEntryIds: Set<Long>,
    val deferredEntryIds: Set<Long>,
)

/** The entry points at an account that does not exist, so no retry can ever settle it. */
class MissingAccountException(message: String) : NoSuchElementException(message)

/**
 * Scenario 11 — settles a chunk of settlement entries, one transaction per entry.
 *
 * A failing entry rolls back only itself, wherever it sits in the chunk, and no account lock is carried
 * over from one entry to the next.
 */
@Service
class SettlementChunkProcessor(
    private val entryRepository: SettlementEntryRepository,
    private val accountRepository: SettlementAccountRepository,
    transactionManager: PlatformTransactionManager,
) {

    private enum class Outcome { SETTLED, FAILED, DEFERRED, SKIPPED }

    private val log = LoggerFactory.getLogger(SettlementChunkProcessor::class.java)

    private val entryTransaction = TransactionTemplate(transactionManager).apply {
        propagationBehavior = TransactionDefinition.PROPAGATION_REQUIRES_NEW
    }

    /**
     * Settles every entry in [entryIds], each in its own transaction.
     * Returns the number of entries settled.
     */
    fun processChunk(entryIds: List<Long>): Int = settleChunk(entryIds).settledCount

    /** Same as [processChunk], but also reports the entries that were not settled. */
    fun settleChunk(entryIds: List<Long>): ChunkResult {
        var settled = 0
        val failedIds = mutableSetOf<Long>()
        val deferredIds = mutableSetOf<Long>()
        for (entryId in entryIds) {
            when (settleIsolated(entryId)) {
                Outcome.SETTLED -> settled++
                Outcome.FAILED -> failedIds.add(entryId)
                Outcome.DEFERRED -> deferredIds.add(entryId)
                Outcome.SKIPPED -> Unit
            }
        }
        return ChunkResult(
            settledCount = settled,
            failedEntryIds = failedIds,
            deferredEntryIds = deferredIds,
        )
    }

    /** FAILED is final, so only errors that are proven to be in the entry's own data lead there. */
    private fun settleIsolated(entryId: Long): Outcome =
        try {
            if (retryTransient { settleEntry(entryId) }) Outcome.SETTLED else Outcome.SKIPPED
        } catch (e: Exception) {
            when {
                e is MissingAccountException || e is DataIntegrityViolationException -> markFailed(entryId, e)

                // Contention outlasted the retries. The next run settles the entry.
                e is TransientDataAccessException -> {
                    log.warn("Entry {} stays PENDING: {}", entryId, e.toString())
                    Outcome.DEFERRED
                }

                // No connection, no transaction, shutdown: every other entry would fail the same way.
                isInfrastructureFailure(e) -> throw e

                // Unknown, possibly a bug in this code. That must not write off healthy entries.
                else -> {
                    log.error("Entry {} stays PENDING after an unexpected error", entryId, e)
                    Outcome.DEFERRED
                }
            }
        }

    /** The entry's own transaction is already rolled back, so the row is PENDING again. */
    private fun markFailed(entryId: Long, cause: Exception): Outcome =
        try {
            val marked = retryTransient { entryRepository.markFailed(entryId, failureReason(cause)) }
            if (marked == 1) Outcome.FAILED else Outcome.SKIPPED
        } catch (e: TransientDataAccessException) {
            log.warn("Entry {} could not be marked FAILED and stays PENDING: {}", entryId, e.toString())
            Outcome.DEFERRED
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
            MissingAccountException("$role account not found: $accountId")
        }

    private fun failureReason(e: Exception): String =
        (e.message ?: e.javaClass.simpleName).take(MAX_REASON_LENGTH)

    companion object {
        private const val MAX_REASON_LENGTH = 255
    }
}
