package com.lab.concurrency.scenario9

/**
 * Domain event published from the outbox and consumed by [OrderProjectionConsumer].
 * [type] is "PAID" or "CANCELLED"; [sequence] increases per order.
 */
data class OrderEvent(
    val eventId: String,
    val orderId: String,
    val type: String,
    val sequence: Long,
)
