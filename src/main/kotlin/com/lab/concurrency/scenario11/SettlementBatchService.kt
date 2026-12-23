package com.lab.concurrency.scenario11

import org.springframework.data.domain.PageRequest
import org.springframework.data.domain.Sort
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
            var page = 0
            while (true) {
                val slice = entryRepository.findByStatus(
                    SettlementEntry.PENDING,
                    PageRequest.of(page, chunkSize, Sort.by("id")),
                )
                if (slice.isEmpty) break

                val ids = slice.content.map { it.id!! }
                // Split the page into up to `parallelism` sub-batches and settle them concurrently.
                val subBatchSize = ceil(ids.size / workers.toDouble()).toInt().coerceAtLeast(1)
                val futures = ids.chunked(subBatchSize).map { sub ->
                    executor.submit<Int> { chunkProcessor.processChunk(sub) }
                }
                for (future in futures) {
                    settled += future.get()
                }
                page++
            }
        } finally {
            executor.shutdownNow()
        }
        return BatchReport(settledCount = settled, failedCount = failedIds.size, failedEntryIds = failedIds)
    }
}
