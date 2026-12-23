package com.lab.concurrency.scenario11

import org.springframework.data.domain.PageRequest
import org.springframework.stereotype.Service
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.Executors
import kotlin.math.ceil

data class BatchReport(
    val settledCount: Int,
    val failedCount: Int,
    val failedEntryIds: Set<Long>,
)

/**
 * Scenario 11 — large settlement batch that pages through PENDING entries with a keyset cursor
 * (id > lastClaimedId) while other rows are inserted and settled concurrently.
 * Each entry is isolated in its own transaction (see [SettlementChunkProcessor]), and a poison
 * pill is recorded as FAILED instead of aborting the batch.
 */
@Service
class SettlementBatchService(
    private val entryRepository: SettlementEntryRepository,
    private val chunkProcessor: SettlementChunkProcessor,
) {

    fun runBatch(chunkSize: Int = 10, parallelism: Int = 2): BatchReport {
        var settled = 0
        val failedIds = ConcurrentLinkedQueue<Long>()
        val workers = parallelism.coerceAtLeast(1)
        val executor = Executors.newFixedThreadPool(workers)
        try {
            var lastClaimedId = 0L
            while (true) {
                val batch = entryRepository.findPageAfter(
                    SettlementEntry.PENDING,
                    lastClaimedId,
                    PageRequest.of(0, chunkSize),
                )
                if (batch.isEmpty()) break

                // Advance the cursor before processing so a failing entry can never stall progress.
                lastClaimedId = batch.last().id!!

                val subBatchSize = ceil(batch.size / workers.toDouble()).toInt().coerceAtLeast(1)
                val futures = batch.map { it.id!! }.chunked(subBatchSize).map { sub ->
                    executor.submit<ChunkOutcome> { chunkProcessor.processChunk(sub) }
                }
                for (future in futures) {
                    val outcome = future.get()
                    settled += outcome.settled
                    failedIds.addAll(outcome.failedEntryIds)
                }
            }
        } finally {
            executor.shutdownNow()
        }
        return BatchReport(
            settledCount = settled,
            failedCount = failedIds.size,
            failedEntryIds = failedIds.toSet(),
        )
    }
}
