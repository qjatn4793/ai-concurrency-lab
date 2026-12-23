package com.lab.concurrency.scenario11

import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional

/**
 * Scenario 11 — settles a chunk of settlement entries.
 */
@Service
class SettlementChunkProcessor(
    private val entryRepository: SettlementEntryRepository,
    private val accountRepository: SettlementAccountRepository,
) {

    /**
     * Applies every entry in [entryIds] inside a single transaction.
     * Returns the number of entries settled.
     */
    @Transactional
    fun processChunk(entryIds: List<Long>): Int {
        var settled = 0
        for (entryId in entryIds) {
            val entry = entryRepository.findById(entryId).orElse(null) ?: continue
            if (entry.status != SettlementEntry.PENDING) continue

            val debit = accountRepository.findByIdForUpdate(entry.debitAccountId)
                .orElseThrow { NoSuchElementException("Debit account not found: ${entry.debitAccountId}") }

            // Simulates the fee/commission lookup that runs between the two row locks.
            Thread.sleep(10)

            val credit = accountRepository.findByIdForUpdate(entry.creditAccountId)
                .orElseThrow { NoSuchElementException("Credit account not found: ${entry.creditAccountId}") }

            debit.balance -= entry.amount
            credit.balance += entry.amount
            entry.status = SettlementEntry.SETTLED
            entryRepository.save(entry)
            settled++
        }
        return settled
    }
}
