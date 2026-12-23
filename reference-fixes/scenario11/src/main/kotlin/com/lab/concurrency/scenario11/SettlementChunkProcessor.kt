package com.lab.concurrency.scenario11

import org.springframework.stereotype.Service
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.transaction.TransactionDefinition
import org.springframework.transaction.support.TransactionTemplate

data class ChunkOutcome(
    val settled: Int,
    val failedEntryIds: List<Long>,
)

/**
 * Scenario 11 — settles a chunk of settlement entries.
 *
 * Each entry runs in its own transaction so one poison-pill row cannot roll back the rest of the
 * chunk, and accounts are always locked in ascending id order so reverse-order transfers
 * (A->B and B->A) cannot deadlock.
 */
@Service
class SettlementChunkProcessor(
    private val entryRepository: SettlementEntryRepository,
    private val accountRepository: SettlementAccountRepository,
    transactionManager: PlatformTransactionManager,
) {

    private val entryTx = TransactionTemplate(transactionManager).apply {
        propagationBehavior = TransactionDefinition.PROPAGATION_REQUIRES_NEW
    }
    private val markFailedTx = TransactionTemplate(transactionManager).apply {
        propagationBehavior = TransactionDefinition.PROPAGATION_REQUIRES_NEW
    }

    fun processChunk(entryIds: List<Long>): ChunkOutcome {
        var settled = 0
        val failed = mutableListOf<Long>()

        for (entryId in entryIds) {
            try {
                val applied = entryTx.execute { settleOne(entryId) } ?: false
                if (applied) settled++
            } catch (e: Exception) {
                markFailed(entryId, e)
                failed.add(entryId)
            }
        }
        return ChunkOutcome(settled = settled, failedEntryIds = failed)
    }

    private fun settleOne(entryId: Long): Boolean {
        val entry = entryRepository.findById(entryId).orElse(null) ?: return false
        if (entry.status != SettlementEntry.PENDING) return false

        // Lock order: always ascending account id, regardless of debit/credit direction.
        val firstId = minOf(entry.debitAccountId, entry.creditAccountId)
        val secondId = maxOf(entry.debitAccountId, entry.creditAccountId)

        val first = accountRepository.findByIdForUpdate(firstId)
            .orElseThrow { NoSuchElementException("Settlement account not found: $firstId") }

        // Simulates the fee/commission lookup that runs between the two row locks.
        Thread.sleep(10)

        val second = accountRepository.findByIdForUpdate(secondId)
            .orElseThrow { NoSuchElementException("Settlement account not found: $secondId") }

        val debit = if (firstId == entry.debitAccountId) first else second
        val credit = if (firstId == entry.debitAccountId) second else first

        debit.balance -= entry.amount
        credit.balance += entry.amount
        entry.status = SettlementEntry.SETTLED
        entryRepository.save(entry)
        return true
    }

    private fun markFailed(entryId: Long, cause: Exception) {
        markFailedTx.executeWithoutResult {
            val entry = entryRepository.findById(entryId).orElse(null) ?: return@executeWithoutResult
            entry.status = SettlementEntry.FAILED
            entry.failureReason = (cause.message ?: cause.javaClass.simpleName).take(255)
            entryRepository.save(entry)
        }
    }
}
