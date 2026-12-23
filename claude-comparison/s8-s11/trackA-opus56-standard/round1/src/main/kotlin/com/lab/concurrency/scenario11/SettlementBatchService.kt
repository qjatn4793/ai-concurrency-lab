package com.lab.concurrency.scenario11

import org.springframework.data.domain.PageRequest
import org.springframework.stereotype.Service
import java.util.concurrent.Executors
import kotlin.math.ceil

data class BatchReport(
    val settledCount: Int,
    val failedCount: Int,
    val failedEntryIds: Set<Long>,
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
                }
                lastId = ids.last()
            }
        } finally {
            executor.shutdownNow()
        }
        return BatchReport(settledCount = settled, failedCount = failedIds.size, failedEntryIds = failedIds)
    }
}
