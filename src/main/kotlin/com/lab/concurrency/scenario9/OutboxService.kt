package com.lab.concurrency.scenario9

import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import java.util.UUID

/**
 * Writes domain events into the transactional outbox.
 */
@Service
class OutboxService(
    private val outboxEventRepository: OutboxEventRepository,
) {

    @Transactional
    fun enqueue(orderId: String, type: String, sequence: Long): String {
        val eventId = UUID.randomUUID().toString()
        outboxEventRepository.save(
            OutboxEvent(
                eventId = eventId,
                aggregateId = orderId,
                eventType = type,
                sequence = sequence,
                status = "PENDING",
            )
        )
        return eventId
    }
}
