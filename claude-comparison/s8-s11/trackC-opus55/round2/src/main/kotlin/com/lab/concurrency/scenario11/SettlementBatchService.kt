package com.lab.concurrency.scenario11

import org.springframework.data.domain.PageRequest
import org.springframework.stereotype.Service
import java.util.concurrent.ExecutionException
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import kotlin.math.ceil

data class BatchReport(
    val settledCount: Int,
    val failedCount: Int,
    val failedEntryIds: Set<Long>,
)

/**
 * Scenario 11 — large settlement batch that walks PENDING entries with a bounded keyset cursor
 * while other entries are being inserted and settled concurrently.
 *
 * Pass 1 covers everything up to the highest id seen at its start. Pass 2 sweeps again from the
 * beginning to pick up rows whose IDENTITY was allocated earlier but committed later, plus entries
 * deferred by transient errors. Each pass is bounded, so concurrent inserts cannot starve the batch.
 */
@Service
class SettlementBatchService(
    private val entryRepository: SettlementEntryRepository,
    private val chunkProcessor: SettlementChunkProcessor,
) {

    fun runBatch(chunkSize: Int = 10, parallelism: Int = 2): BatchReport {
        val pageSize = chunkSize.coerceAtLeast(1)
        val workers = parallelism.coerceAtLeast(1)
        val executor = Executors.newFixedThreadPool(workers)
        var total = ChunkResult.EMPTY
        try {
            repeat(PASSES) {
                total += runPass(executor, pageSize, workers)
            }
        } finally {
            executor.shutdownNow()
        }
        return BatchReport(
            settledCount = total.settledCount,
            failedCount = total.failedEntryIds.size,
            failedEntryIds = total.failedEntryIds,
        )
    }

    private fun runPass(executor: ExecutorService, pageSize: Int, workers: Int): ChunkResult {
        val upperId = entryRepository.findTopByOrderByIdDesc()?.id ?: return ChunkResult.EMPTY
        var result = ChunkResult.EMPTY
        var lastId = 0L
        while (true) {
            val page = entryRepository.findByStatusAndIdGreaterThanAndIdLessThanEqualOrderByIdAsc(
                SettlementEntry.PENDING,
                lastId,
                upperId,
                PageRequest.of(0, pageSize),
            )
            if (page.isEmpty()) return result

            val ids = page.map { it.id!! }
            lastId = ids.last()

            // Split the page into up to `parallelism` sub-batches and settle them concurrently.
            val subBatchSize = ceil(ids.size / workers.toDouble()).toInt().coerceAtLeast(1)
            val futures = ids.chunked(subBatchSize).map { sub ->
                executor.submit<ChunkResult> { chunkProcessor.settleChunk(sub) }
            }
            try {
                for (future in futures) {
                    result += future.get()
                }
            } catch (e: ExecutionException) {
                futures.forEach { it.cancel(true) }
                throw e.cause ?: e
            }
        }
    }

    companion object {
        private const val PASSES = 2
    }
}
