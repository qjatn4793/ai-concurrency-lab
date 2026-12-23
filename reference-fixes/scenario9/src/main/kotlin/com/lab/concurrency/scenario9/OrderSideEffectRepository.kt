package com.lab.concurrency.scenario9

import org.springframework.data.jpa.repository.JpaRepository

interface OrderSideEffectRepository : JpaRepository<OrderSideEffect, Long> {

    fun findAllByOrderId(orderId: String): List<OrderSideEffect>

    fun existsByEventId(eventId: String): Boolean
}
