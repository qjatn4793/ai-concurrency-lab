package com.lab.concurrency.scenario11

import jakarta.persistence.LockTimeoutException
import jakarta.persistence.PessimisticLockException
import jakarta.persistence.QueryTimeoutException
import org.springframework.dao.TransientDataAccessException
import org.springframework.stereotype.Service
import org.springframework.transaction.CannotCreateTransactionException
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.transaction.TransactionDefinition
import org.springframework.transaction.support.TransactionTemplate
import java.sql.SQLException
import java.sql.SQLTransientException
import java.util.concurrent.ThreadLocalRandom

data class ChunkResult(
    val settledCount: Int,
    val failedEntryIds: Set<Long>,
    /** Entries left PENDING after transient errors; a later pass/run retries them. */
    val deferredEntryIds: Set<Long> = emptySet(),
) {
    operator fun plus(other: ChunkResult): ChunkResult = ChunkResult(
        settledCount = settledCount + other.settledCount,
        failedEntryIds = failedEntryIds + other.failedEntryIds,
        deferredEntryIds = deferredEntryIds + other.deferredEntryIds,
    )

    companion object {
        val EMPTY = ChunkResult(0, emptySet())
    }
}

/**
 * Scenario 11 — settles a chunk of settlement entries.
 *
 * Locking: entry rows (ascending id) then all involved accounts (ascending id), all up front,
 * no further locks afterwards — one global order, so no wait cycle.
 *
 * Error classification:
 *  - permanent data errors (missing account, non-positive amount, self transfer, other
 *    non-transient exceptions) => entry FAILED, rest of the chunk unaffected;
 *  - transient errors (deadlock, lock/query timeout, pool exhaustion) => retried with backoff,
 *    then left PENDING (deferred), never FAILED;
 *  - interruption => re-thrown, nothing marked.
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
        if (ids.isEmpty()) return ChunkResult.EMPTY

        val chunkError: RuntimeException = try {
            return withTransientRetry { applyInNewTransaction(ids) }
        } catch (e: RuntimeException) {
            rethrowIfInterrupted(e)
            e
        }

        if (ids.size == 1) return resolveFailure(ids.single(), chunkError)

        // Scan mode: isolate the offending entry; every other entry is settled on its own.
        var result = ChunkResult.EMPTY
        for (id in ids) {
            result += try {
                withTransientRetry { applyInNewTransaction(listOf(id)) }
            } catch (e: RuntimeException) {
                rethrowIfInterrupted(e)
                resolveFailure(id, e)
            }
        }
        return result
    }

    private fun applyInNewTransaction(sortedIds: List<Long>): ChunkResult =
        requiresNew.execute { applyChunk(sortedIds) } ?: ChunkResult.EMPTY

    private fun applyChunk(sortedIds: List<Long>): ChunkResult {
        // 1) Lock entries in ascending id order; skip anything already terminal.
        val entries = sortedIds
            .mapNotNull { entryRepository.findByIdForUpdate(it).orElse(null) }
            .filter { it.status == SettlementEntry.PENDING }
        if (entries.isEmpty()) return ChunkResult.EMPTY

        // 2) Lock every involved account in ascending id order, all up front.
        val accountIds = entries.flatMapTo(sortedSetOf()) { listOf(it.debitAccountId, it.creditAccountId) }
        val accounts = HashMap<Long, SettlementAccount>()
        for (accountId in accountIds) {
            accountRepository.findByIdForUpdate(accountId).ifPresent { accounts[accountId] = it }
        }

        // 3) Validate and apply.
        var settled = 0
        val failed = mutableSetOf<Long>()
        for (entry in entries) {
            val debit = accounts[entry.debitAccountId]
            val credit = accounts[entry.creditAccountId]
            val validationError = when {
                debit == null -> "Debit account not found: ${entry.debitAccountId}"
                credit == null -> "Credit account not found: ${entry.creditAccountId}"
                entry.amount <= 0 -> "Amount must be positive: ${entry.amount}"
                entry.debitAccountId == entry.creditAccountId -> "Debit and credit account are identical: ${entry.debitAccountId}"
                else -> null
            }
            if (validationError != null) {
                entry.status = SettlementEntry.FAILED
                entry.failureReason = validationError.take(255)
                entryRepository.save(entry)
                failed += entry.id!!
                continue
            }

            // Simulates the fee/commission lookup (no new locks are taken here).
            Thread.sleep(10)

            debit!!.balance -= entry.amount
            credit!!.balance += entry.amount
            entry.status = SettlementEntry.SETTLED
            entryRepository.save(entry)
            settled++
        }
        return ChunkResult(settled, failed)
    }

    private fun resolveFailure(entryId: Long, error: RuntimeException): ChunkResult =
        if (isTransient(error)) {
            ChunkResult(0, emptySet(), setOf(entryId))
        } else if (markFailed(entryId, error)) {
            ChunkResult(0, setOf(entryId))
        } else {
            ChunkResult.EMPTY
        }

    /** Marks a single entry FAILED in its own transaction. Returns true if it was PENDING. */
    private fun markFailed(entryId: Long, cause: Throwable): Boolean =
        withTransientRetry {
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

    private fun <T> withTransientRetry(block: () -> T): T {
        var attempt = 1
        while (true) {
            try {
                return block()
            } catch (e: RuntimeException) {
                rethrowIfInterrupted(e)
                if (!isTransient(e) || attempt >= MAX_TRANSIENT_ATTEMPTS) throw e
                Thread.sleep(RETRY_BACKOFF_MILLIS * attempt + ThreadLocalRandom.current().nextLong(RETRY_BACKOFF_MILLIS))
                attempt++
            }
        }
    }

    private fun isTransient(error: Throwable): Boolean =
        causeChain(error).any {
            it is TransientDataAccessException ||
                it is CannotCreateTransactionException ||
                it is PessimisticLockException ||
                it is LockTimeoutException ||
                it is QueryTimeoutException ||
                it is SQLTransientException ||
                (it is SQLException && (it.sqlState?.startsWith("40") == true || it.errorCode == H2_LOCK_TIMEOUT))
        }

    private fun rethrowIfInterrupted(error: RuntimeException) {
        if (Thread.currentThread().isInterrupted || causeChain(error).any { it is InterruptedException }) {
            Thread.currentThread().interrupt()
            throw error
        }
    }

    private fun causeChain(error: Throwable): Sequence<Throwable> =
        generateSequence(error) { it.cause }.take(16)

    companion object {
        private const val MAX_TRANSIENT_ATTEMPTS = 3
        private const val RETRY_BACKOFF_MILLIS = 20L
        private const val H2_LOCK_TIMEOUT = 50200
    }
}
