package com.lab.concurrency.scenario11

import org.springframework.data.domain.PageRequest
import org.springframework.stereotype.Service
import java.util.concurrent.Executors
import kotlin.math.ceil

/**
 * [deferredEntryIds] kept failing with transient errors. They are still PENDING and will be
 * picked up by the next run.
 */
data class BatchReport(
    val settledCount: Int,
    val failedCount: Int,
    val failedEntryIds: Set<Long>,
    val deferredEntryIds: Set<Long> = emptySet(),
)

/**
 * Scenario 11 — large settlement batch that pages through PENDING entries while
 * other entries are being inserted and settled concurrently.
 */
@Service
class SettlementBatchService(
    private val entryRepository: SettlementEntryRepository,
    private val chunkProcessor: SettlementChunkProcessor,
) {

    fun runBatch(chunkSize: Int = 10, parallelism: Int = 2): BatchReport {
        var settled = 0
        val failedIds = mutableSetOf<Long>()
        var deferredIds = mutableSetOf<Long>()
        val workers = parallelism.coerceAtLeast(1)
        val executor = Executors.newFixedThreadPool(workers)
        try {
            // Keyset cursor: independent of how many earlier rows have left PENDING.
            var lastId = 0L
            while (true) {
                val entries = entryRepository.findByStatusAndIdGreaterThanOrderByIdAsc(
                    SettlementEntry.PENDING,
                    lastId,
                    PageRequest.of(0, chunkSize),
                )
                if (entries.isEmpty()) break

                val ids = entries.map { it.id!! }
                // Split the page into up to `parallelism` sub-batches and settle them concurrently.
                val subBatchSize = ceil(ids.size / workers.toDouble()).toInt().coerceAtLeast(1)
                val futures = ids.chunked(subBatchSize).map { sub ->
                    executor.submit<ChunkResult> { chunkProcessor.processEntries(sub) }
                }
                for (future in futures) {
                    val result = future.get()
                    settled += result.settledCount
                    failedIds.addAll(result.failedEntryIds)
                    deferredIds.addAll(result.deferredEntryIds)
                }
                lastId = ids.last()
            }
        } finally {
            executor.shutdownNow()
        }

        // The cursor has passed the deferred entries, so give them a few calmer, serial attempts.
        var round = 1
        while (deferredIds.isNotEmpty() && round <= DEFERRED_ROUNDS) {
            Thread.sleep(DEFERRED_BACKOFF_MILLIS * round)
            val result = chunkProcessor.processEntries(deferredIds.sorted())
            settled += result.settledCount
            failedIds.addAll(result.failedEntryIds)
            deferredIds = result.deferredEntryIds.toMutableSet()
            round++
        }

        return BatchReport(
            settledCount = settled,
            failedCount = failedIds.size,
            failedEntryIds = failedIds,
            deferredEntryIds = deferredIds,
        )
    }

    companion object {
        private const val DEFERRED_ROUNDS = 3
        private const val DEFERRED_BACKOFF_MILLIS = 200L
    }
}
