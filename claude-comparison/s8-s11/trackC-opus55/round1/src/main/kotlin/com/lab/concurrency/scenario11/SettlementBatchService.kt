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
 * Scenario 11 — large settlement batch that walks PENDING entries with a keyset cursor
 * (id > lastId) while other entries are being inserted and settled concurrently.
 */
@Service
class SettlementBatchService(
    private val entryRepository: SettlementEntryRepository,
    private val chunkProcessor: SettlementChunkProcessor,
) {

    fun runBatch(chunkSize: Int = 10, parallelism: Int = 2): BatchReport {
        var settled = 0
        val failedIds = mutableSetOf<Long>()
        val pageSize = chunkSize.coerceAtLeast(1)
        val workers = parallelism.coerceAtLeast(1)
        val executor = Executors.newFixedThreadPool(workers)
        try {
            var lastId = 0L
            while (true) {
                val page = entryRepository.findByStatusAndIdGreaterThanOrderByIdAsc(
                    SettlementEntry.PENDING,
                    lastId,
                    PageRequest.of(0, pageSize),
                )
                if (page.isEmpty()) break

                val ids = page.map { it.id!! }
                lastId = ids.last()

                // Split the page into up to `parallelism` sub-batches and settle them concurrently.
                val subBatchSize = ceil(ids.size / workers.toDouble()).toInt().coerceAtLeast(1)
                val futures = ids.chunked(subBatchSize).map { sub ->
                    executor.submit<ChunkResult> { chunkProcessor.settleChunk(sub) }
                }
                for (future in futures) {
                    val result = future.get()
                    settled += result.settledCount
                    failedIds += result.failedEntryIds
                }
            }
        } finally {
            executor.shutdownNow()
        }
        return BatchReport(settledCount = settled, failedCount = failedIds.size, failedEntryIds = failedIds)
    }
}
