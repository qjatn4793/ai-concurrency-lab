package com.lab.concurrency.scenario11

import org.springframework.stereotype.Service
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.transaction.TransactionDefinition
import org.springframework.transaction.support.TransactionTemplate

data class ChunkResult(
    val settledCount: Int,
    val failedEntryIds: Set<Long>,
)

/**
 * Scenario 11 — settles a chunk of settlement entries.
 *
 * Lock discipline (deadlock-free): all entry rows of the chunk are locked first in ascending id
 * order, then all involved accounts in ascending id order — before any balance is touched — and
 * no further locks are taken. Every chunk uses the same global order, so no wait cycle can form.
 *
 * Failure isolation: entries referencing missing accounts are marked FAILED inside the chunk.
 * On any unexpected exception the chunk is rolled back and re-run entry by entry (scan mode),
 * so only the offending entry ends up FAILED.
 */
@Service
class SettlementChunkProcessor(
    private val entryRepository: SettlementEntryRepository,
    private val accountRepository: SettlementAccountRepository,
    transactionManager: PlatformTransactionManager,
) {

    private val requiresNew = TransactionTemplate(transactionManager).apply {
        propagationBehavior = TransactionDefinition.PROPAGATION_REQUIRES_NEW
    }

    /**
     * Settles every entry in [entryIds]. Returns the number of entries settled.
     */
    fun processChunk(entryIds: List<Long>): Int = settleChunk(entryIds).settledCount

    fun settleChunk(entryIds: List<Long>): ChunkResult {
        val ids = entryIds.distinct().sorted()
        if (ids.isEmpty()) return ChunkResult(0, emptySet())

        return try {
            requiresNew.execute { applyChunk(ids) } ?: ChunkResult(0, emptySet())
        } catch (e: RuntimeException) {
            if (ids.size == 1) {
                val id = ids.single()
                if (markFailed(id, e)) ChunkResult(0, setOf(id)) else ChunkResult(0, emptySet())
            } else {
                var settled = 0
                val failed = mutableSetOf<Long>()
                for (id in ids) {
                    val single = settleChunk(listOf(id))
                    settled += single.settledCount
                    failed += single.failedEntryIds
                }
                ChunkResult(settled, failed)
            }
        }
    }

    private fun applyChunk(sortedIds: List<Long>): ChunkResult {
        // 1) Lock entries in ascending id order; skip anything already terminal.
        val entries = sortedIds
            .mapNotNull { entryRepository.findByIdForUpdate(it).orElse(null) }
            .filter { it.status == SettlementEntry.PENDING }
        if (entries.isEmpty()) return ChunkResult(0, emptySet())

        // 2) Lock every involved account in ascending id order, all up front.
        val accountIds = entries.flatMapTo(sortedSetOf()) { listOf(it.debitAccountId, it.creditAccountId) }
        val accounts = HashMap<Long, SettlementAccount>()
        for (accountId in accountIds) {
            accountRepository.findByIdForUpdate(accountId).ifPresent { accounts[accountId] = it }
        }

        // 3) Apply.
        var settled = 0
        val failed = mutableSetOf<Long>()
        for (entry in entries) {
            val debit = accounts[entry.debitAccountId]
            val credit = accounts[entry.creditAccountId]
            if (debit == null || credit == null) {
                entry.status = SettlementEntry.FAILED
                entry.failureReason = if (debit == null) {
                    "Debit account not found: ${entry.debitAccountId}"
                } else {
                    "Credit account not found: ${entry.creditAccountId}"
                }
                entryRepository.save(entry)
                failed += entry.id!!
                continue
            }

            // Simulates the fee/commission lookup (no new locks are taken here).
            Thread.sleep(10)

            debit.balance -= entry.amount
            credit.balance += entry.amount
            entry.status = SettlementEntry.SETTLED
            entryRepository.save(entry)
            settled++
        }
        return ChunkResult(settled, failed)
    }

    /** Marks a single entry FAILED in its own transaction. Returns true if it was PENDING. */
    private fun markFailed(entryId: Long, cause: Throwable): Boolean =
        requiresNew.execute {
            val entry = entryRepository.findByIdForUpdate(entryId).orElse(null)
            if (entry == null || entry.status != SettlementEntry.PENDING) {
                false
            } else {
                entry.status = SettlementEntry.FAILED
                entry.failureReason = "${cause.javaClass.simpleName}: ${cause.message}".take(255)
                entryRepository.save(entry)
                true
            }
        } ?: false
}
