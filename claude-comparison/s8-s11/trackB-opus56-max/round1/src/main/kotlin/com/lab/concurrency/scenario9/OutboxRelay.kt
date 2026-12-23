package com.lab.concurrency.scenario9

import org.springframework.data.domain.PageRequest
import org.springframework.stereotype.Service

/**
 * Scenario 9 — outbox relay. Several instances of this class run at the same time.
 */
@Service
class OutboxRelay(
    private val outboxEventRepository: OutboxEventRepository,
    private val publisher: RecordingEventPublisher,
) {

    /**
     * Claims outbox rows one by one and publishes the ones this relay won.

     * Returns the number of rows handled in this pass.
     */
    fun relayOnce(relayId: String, batchSize: Int = 5): Int {
        val candidates = outboxEventRepository.findClaimable(
            System.currentTimeMillis(),
            PageRequest.of(0, batchSize),
        )

        var handled = 0
        for (outbox in candidates) {
            val id = outbox.id!!
            val claimedAt = System.currentTimeMillis()
            val leaseUntil = claimedAt + LEASE_MILLIS

            // Committed before publishing, so every other relay already sees this row as taken.
            if (outboxEventRepository.claim(id, relayId, claimedAt, leaseUntil) == 0) continue


            publisher.publish(outbox.toEvent(), relayId)

            // 0 rows here means the lease ran out while publishing and another relay took over. The event
            // may then be delivered twice, which the idempotent consumer absorbs.
            outboxEventRepository.markPublished(id, relayId, leaseUntil, System.currentTimeMillis())
            handled++
        }
        return handled
    }

    companion object {
        /** Must be much longer than one publish call; a crashed relay blocks its row for this long. */
        const val LEASE_MILLIS = 30_000L
    }
}
