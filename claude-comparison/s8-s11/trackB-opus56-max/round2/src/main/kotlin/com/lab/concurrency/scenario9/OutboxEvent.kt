package com.lab.concurrency.scenario9

import jakarta.persistence.Column
import jakarta.persistence.Entity
import jakarta.persistence.GeneratedValue
import jakarta.persistence.GenerationType
import jakarta.persistence.Id
import jakarta.persistence.Table
import jakarta.persistence.UniqueConstraint

/**
 * Transactional outbox row for Scenario 9.
 *
 * Status: PENDING -> PROCESSING (leased by one relay) -> PUBLISHED.
 *
 * The consumer orders events by sequence alone, so a sequence has to be unique within its aggregate.
 */
@Entity
@Table(
    name = "outbox_events",
    uniqueConstraints = [
        UniqueConstraint(
            name = "uk_outbox_events_aggregate_sequence",
            columnNames = ["aggregate_id", "sequence_no"],
        ),
    ],
)
class OutboxEvent(
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    var id: Long? = null,


    @Column(name = "event_id", nullable = false, unique = true, length = 64)
    var eventId: String = "",

    @Column(name = "aggregate_id", nullable = false, length = 64)
    var aggregateId: String = "",

    @Column(name = "event_type", nullable = false, length = 32)
    var eventType: String = "",

    @Column(name = "sequence_no", nullable = false)
    var sequence: Long = 0,

    @Column(name = "status", nullable = false, length = 32)
    var status: String = "PENDING",

    @Column(name = "lease_owner", length = 64)
    var leaseOwner: String? = null,

    @Column(name = "lease_until")
    var leaseUntil: Long? = null,

    @Column(name = "published_at")
    var publishedAt: Long? = null,
) {
    fun toEvent(): OrderEvent = OrderEvent(
        eventId = eventId,
        orderId = aggregateId,
        type = eventType,
        sequence = sequence,
    )
}
