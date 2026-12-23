package com.lab.concurrency.scenario11

import org.slf4j.LoggerFactory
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

    private val log = LoggerFactory.getLogger(SettlementBatchService::class.java)

    fun runBatch(chunkSize: Int = 10, parallelism: Int = 2): BatchReport {
        var settled = 0
        val failedIds = mutableSetOf<Long>()
        val deferredIds = mutableSetOf<Long>()
        val workers = parallelism.coerceAtLeast(1)
        val executor = Executors.newFixedThreadPool(workers)
        try {
            // Keyset cursor. Settled rows leave the PENDING result set, so an offset would skip as many
            // rows as were just processed; "id > lastId" does not depend on what was removed.
            var lastId = 0L
            while (true) {
                val ids = entryRepository.findIdsAfter(
                    SettlementEntry.PENDING,
                    lastId,
                    PageRequest.of(0, chunkSize),
                )
                if (ids.isEmpty()) break

                // Split the page into up to `parallelism` sub-batches and settle them concurrently.
                val subBatchSize = ceil(ids.size / workers.toDouble()).toInt().coerceAtLeast(1)
                val futures = ids.chunked(subBatchSize).map { sub ->
                    executor.submit<ChunkResult> { chunkProcessor.settleChunk(sub) }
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
        if (deferredIds.isNotEmpty()) {
            log.warn("{} entries stay PENDING for the next run: {}", deferredIds.size, deferredIds)
        }
        return BatchReport(settledCount = settled, failedCount = failedIds.size, failedEntryIds = failedIds)
    }
}
