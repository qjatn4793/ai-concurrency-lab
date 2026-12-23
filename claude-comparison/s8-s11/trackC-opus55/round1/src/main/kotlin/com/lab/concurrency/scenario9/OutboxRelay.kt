package com.lab.concurrency.scenario9

import org.springframework.data.domain.PageRequest
import org.springframework.stereotype.Service

/**
 * Scenario 9 — outbox relay. Several instances of this class run at the same time.
 *
 * Each row is claimed with an atomic conditional UPDATE (lease) before publishing, so only one
 * relay publishes it. If a relay dies mid-publish the lease expires and another relay retries
 * (at-least-once); the consumer de-duplicates by eventId/sequence.
 */
@Service
class OutboxRelay(
    private val outboxEventRepository: OutboxEventRepository,
    private val publisher: RecordingEventPublisher,

) {

    /**
     * Polls claimable outbox rows and publishes the ones this relay wins.
     * Returns the number of rows handled (claimed and published) in this pass.
     */
    fun relayOnce(relayId: String, batchSize: Int = 5): Int {
        val candidates = outboxEventRepository.findClaimable(
            System.currentTimeMillis(),
            PageRequest.of(0, batchSize.coerceAtLeast(1)),
        )

        var handled = 0
        for (candidate in candidates) {
            val id = candidate.id ?: continue
            val now = System.currentTimeMillis()

            if (outboxEventRepository.claim(id, relayId, now + LEASE_MILLIS, now) == 0) {
                continue // another relay owns this row
            }

            publisher.publish(candidate.toEvent(), relayId)

            // 0 means our lease expired and another relay took over; the duplicate is absorbed downstream.
            outboxEventRepository.markPublished(id, relayId, System.currentTimeMillis())
            handled++
        }
        return handled
    }

    companion object {
        const val LEASE_MILLIS = 30_000L
    }

}
