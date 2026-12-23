package com.lab.concurrency.scenario9

import org.springframework.stereotype.Component
import java.util.concurrent.CopyOnWriteArrayList

data class DeliveryReceipt(
    val eventId: String,
    val orderId: String,
    val relayId: String,
)

/**
 * In-memory stand-in for a message broker. Records every publish call, duplicates included.
 */
@Component
class RecordingEventPublisher {

    private val deliveries = CopyOnWriteArrayList<DeliveryReceipt>()

    fun publish(event: OrderEvent, relayId: String) {
        // Simulates broker publish + ack latency while the relay has no exclusive claim on the row.
        Thread.sleep(3)
        deliveries.add(DeliveryReceipt(eventId = event.eventId, orderId = event.orderId, relayId = relayId))
    }

    fun allDeliveries(): List<DeliveryReceipt> = deliveries.toList()

    fun clear() {
        deliveries.clear()
    }
}
