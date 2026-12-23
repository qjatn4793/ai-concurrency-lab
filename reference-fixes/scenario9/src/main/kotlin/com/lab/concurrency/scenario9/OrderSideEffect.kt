package com.lab.concurrency.scenario9

import jakarta.persistence.Column
import jakarta.persistence.Entity
import jakarta.persistence.GeneratedValue
import jakarta.persistence.GenerationType
import jakarta.persistence.Id
import jakarta.persistence.Table
import jakarta.persistence.UniqueConstraint

/**
 * External side effect (payment capture, cancellation notice) produced by the consumer.
 * Every applied event produces exactly one row; the unique constraint on event_id makes a
 * duplicate side effect impossible even if two duplicate events race.
 */
@Entity
@Table(
    name = "order_side_effects",
    uniqueConstraints = [UniqueConstraint(name = "uk_order_side_effects_event", columnNames = ["event_id"])],
)
class OrderSideEffect(
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    var id: Long? = null,

    @Column(name = "order_id", nullable = false, length = 64)
    var orderId: String = "",

    @Column(name = "event_id", nullable = false, length = 64)
    var eventId: String = "",

    @Column(name = "effect_type", nullable = false, length = 32)
    var effectType: String = "",
)
