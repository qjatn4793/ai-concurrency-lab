package com.lab.concurrency.scenario9

import org.springframework.data.domain.PageRequest
import org.springframework.data.domain.Sort
import org.springframework.stereotype.Service

/**
 * Scenario 9 — outbox relay. Several instances of this class run at the same time.
 *
 * Each row is claimed with an atomic conditional UPDATE (PENDING -> PROCESSING with a lease)
 * before it is published, so two relays can never publish the same row.
 */
@Service
class OutboxRelay(
    private val outboxEventRepository: OutboxEventRepository,
    private val publisher: RecordingEventPublisher,
) {

    /**
     * Claims up to [batchSize] PENDING rows and publishes them to the broker.
     * Returns the number of rows claimed (and published) in this pass.
     */
    fun relayOnce(relayId: String, batchSize: Int = 5): Int {
        val candidates = outboxEventRepository.findByStatus(
            "PENDING",
            PageRequest.of(0, batchSize * RELAY_OVERFETCH, Sort.by("id")),
        )

        var handled = 0
        for (candidate in candidates) {
            if (handled >= batchSize) break
            val id = candidate.id ?: continue

            val claimed = outboxEventRepository.claim(id, relayId, System.currentTimeMillis() + LEASE_MILLIS)
            if (claimed == 0) continue // another relay owns this row

            val row = outboxEventRepository.findById(id).orElse(null) ?: continue
            if (row.status != "PROCESSING" || row.leaseOwner != relayId) continue

            publisher.publish(row.toEvent(), relayId)

            row.status = "PUBLISHED"
            row.publishedAt = System.currentTimeMillis()
            outboxEventRepository.save(row)
            handled++
        }
        return handled
    }

    companion object {
        const val LEASE_MILLIS = 5_000L
        private const val RELAY_OVERFETCH = 4
    }
}
