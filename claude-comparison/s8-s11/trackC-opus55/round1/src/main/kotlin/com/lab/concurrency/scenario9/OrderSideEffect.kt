package com.lab.concurrency.scenario9

import jakarta.persistence.Column
import jakarta.persistence.Entity
import jakarta.persistence.GeneratedValue
import jakarta.persistence.GenerationType
import jakarta.persistence.Id
import jakarta.persistence.Table

/**
 * External side effect (payment capture, cancellation notice) produced by the consumer.
 * Every applied event should produce exactly one row — enforced by the unique event_id.
 */
@Entity
@Table(name = "order_side_effects")
class OrderSideEffect(
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    var id: Long? = null,

    @Column(name = "order_id", nullable = false, length = 64)
    var orderId: String = "",

    @Column(name = "event_id", nullable = false, unique = true, length = 64)
    var eventId: String = "",

    @Column(name = "effect_type", nullable = false, length = 32)
    var effectType: String = "",
)
