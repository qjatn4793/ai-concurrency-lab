package com.lab.concurrency.scenario9

import org.springframework.data.domain.PageRequest
import org.springframework.data.domain.Sort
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
     * Polls PENDING outbox rows and publishes them to the broker.
     * Returns the number of rows handled in this pass.
     */
    fun relayOnce(relayId: String, batchSize: Int = 5): Int {
        val batch = outboxEventRepository.findByStatus(
            "PENDING",
            PageRequest.of(0, batchSize, Sort.by("id")),
        )

        for (outbox in batch) {
            publisher.publish(outbox.toEvent(), relayId)

            outbox.status = "PUBLISHED"
            outbox.publishedAt = System.currentTimeMillis()
            outboxEventRepository.save(outbox)
        }
        return batch.size
    }
}
