package com.lab.concurrency.scenario9

import jakarta.persistence.Column
import jakarta.persistence.Entity
import jakarta.persistence.Id
import jakarta.persistence.Table

/**
 * Read-model projection of an order maintained by [OrderProjectionConsumer].
 */
@Entity
@Table(name = "projected_orders")
class ProjectedOrder(
    @Id
    @Column(name = "order_id", length = 64)
    var orderId: String = "",

    @Column(name = "status", nullable = false, length = 32)
    var status: String = "CREATED",

    @Column(name = "last_sequence", nullable = false)
    var lastSequence: Long = 0,

    @Column(name = "updated_at", nullable = false)
    var updatedAt: Long = 0,
)
