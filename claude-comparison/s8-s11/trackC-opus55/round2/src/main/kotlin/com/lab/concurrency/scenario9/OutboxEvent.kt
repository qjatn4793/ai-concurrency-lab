package com.lab.concurrency.scenario9

import jakarta.persistence.Column
import jakarta.persistence.Entity
import jakarta.persistence.GeneratedValue
import jakarta.persistence.GenerationType
import jakarta.persistence.Id
import jakarta.persistence.Table

/**
 * Transactional outbox row for Scenario 9.
 *
 * Status flow: PENDING -> PROCESSING (leased) -> PUBLISHED, or -> PENDING again on publish
 * failure, or -> DEAD after [attempts] reaches the relay's limit.
 * [claimVersion] increases on every claim and acts as the fencing token of the current lease.
 */

@Entity
@Table(name = "outbox_events")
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

    @Column(name = "attempts", nullable = false)

    var attempts: Int = 0,

    @Column(name = "claim_version", nullable = false)
    var claimVersion: Long = 0,

    @Column(name = "last_error", length = 255)
    var lastError: String? = null,
) {
    fun toEvent(): OrderEvent = OrderEvent(
        eventId = eventId,
        orderId = aggregateId,
        type = eventType,
        sequence = sequence,
    )
}
