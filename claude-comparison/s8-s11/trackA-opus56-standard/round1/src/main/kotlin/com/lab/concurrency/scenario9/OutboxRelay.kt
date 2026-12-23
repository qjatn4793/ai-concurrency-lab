package com.lab.concurrency.scenario9

import org.springframework.data.domain.PageRequest
import org.springframework.stereotype.Service

/**
 * Scenario 9 — outbox relay. Several instances of this class run at the same time.
 *
 * Each row is claimed with an atomic conditional update that commits before the broker call, so
 * concurrent relays never publish the same row while its lease is valid. If a relay crashes, the
 * lease expires and another relay republishes: delivery is at-least-once across crashes.
 */
@Service
class OutboxRelay(
    private val outboxEventRepository: OutboxEventRepository,
    private val publisher: RecordingEventPublisher,

) {

    /**
     * Claims outstanding outbox rows and publishes them to the broker.
     * Returns the number of rows handled in this pass; 0 means that nothing was claimable.
     */
    fun relayOnce(relayId: String, batchSize: Int = 5): Int {
        while (true) {
            val candidates = outboxEventRepository.findClaimable(
                System.currentTimeMillis(),
                PageRequest.of(0, batchSize),
            )
            if (candidates.isEmpty()) return 0

            val handled = candidates.count { publishIfClaimed(it, relayId) }
            if (handled > 0) return handled

            // Other relays won every candidate; look again instead of reporting an empty outbox.
        }
    }

    private fun publishIfClaimed(outbox: OutboxEvent, relayId: String): Boolean {
        val outboxId = outbox.id!!
        val now = System.currentTimeMillis()
        val leaseUntil = now + LEASE_MILLIS
        if (outboxEventRepository.claim(outboxId, relayId, leaseUntil, now) == 0) return false

        try {
            publisher.publish(outbox.toEvent(), relayId)
        } catch (e: Exception) {
            outboxEventRepository.releaseClaim(outboxId, relayId, leaseUntil)
            throw e
        }


        outboxEventRepository.markPublished(outboxId, relayId, leaseUntil, System.currentTimeMillis())
        return true
    }

    companion object {
        /** Must comfortably exceed the worst-case latency of a single publish call. */
        const val LEASE_MILLIS = 30_000L
    }
}
