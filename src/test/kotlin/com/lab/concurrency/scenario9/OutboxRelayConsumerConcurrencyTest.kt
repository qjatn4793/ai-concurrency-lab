package com.lab.concurrency.scenario9

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

/**
 * Scenario 9 invariants:
 * 1. Several outbox relay instances polling concurrently must publish every outbox row exactly once.
 * 2. The consumer must be idempotent on duplicate deliveries and must ignore late / out-of-order events:
 *    - a late PAID event must never regress a CANCELLED order,
 *    - duplicate events must not create duplicate side effects.
 */
@SpringBootTest
class OutboxRelayConsumerConcurrencyTest {

    @Autowired
    private lateinit var outboxService: OutboxService

    @Autowired
    private lateinit var outboxRelay: OutboxRelay

    @Autowired
    private lateinit var outboxEventRepository: OutboxEventRepository

    @Autowired
    private lateinit var publisher: RecordingEventPublisher

    @Autowired
    private lateinit var consumer: OrderProjectionConsumer

    @Autowired
    private lateinit var projectedOrderRepository: ProjectedOrderRepository

    @Autowired
    private lateinit var orderSideEffectRepository: OrderSideEffectRepository

    @BeforeEach
    fun cleanUp() {
        orderSideEffectRepository.deleteAll()
        projectedOrderRepository.deleteAll()
        outboxEventRepository.deleteAll()
        publisher.clear()
    }

    @Test
    fun `concurrent relays publish each outbox event exactly once and the consumer ignores duplicates and late events`() {
        // ---- Part 1: four relay instances poll the outbox at the same time.
        val totalEvents = 20
        repeat(totalEvents) { i ->
            outboxService.enqueue(
                orderId = "outbox-order-${i % 4}",
                type = if (i % 2 == 0) "PAID" else "CANCELLED",
                sequence = (i / 4) + 1L,
            )
        }

        val relayCount = 4
        val pool = Executors.newFixedThreadPool(relayCount)
        val ready = CountDownLatch(relayCount)
        val start = CountDownLatch(1)
        val failures = ConcurrentLinkedQueue<Throwable>()
        try {
            val futures = (1..relayCount).map { r ->
                pool.submit<Int> {
                    ready.countDown()
                    start.await()
                    var handled = 0
                    var guard = 0
                    while (guard++ < 100) {
                        val processed = outboxRelay.relayOnce("relay-$r", 5)
                        if (processed == 0) break
                        handled += processed
                    }
                    handled
                }
            }
            assertTrue(ready.await(10, TimeUnit.SECONDS), "Relay workers did not become ready in time")
            start.countDown()
            futures.forEach { future ->
                try {
                    future.get(60, TimeUnit.SECONDS)
                } catch (t: Throwable) {
                    failures.add(t)
                }
            }
        } finally {
            pool.shutdownNow()
        }

        assertTrue(
            failures.isEmpty(),
            "Expected every relay worker to finish without error, but ${failures.size} failed: ${summarize(failures)}",
        )
        val deliveries = publisher.allDeliveries()
        val distinctDelivered = deliveries.map { it.eventId }.toSet()
        assertEquals(
            totalEvents,
            distinctDelivered.size,
            "Expected all $totalEvents outbox events to be delivered, but only ${distinctDelivered.size} distinct events arrived.",
        )
        assertEquals(
            totalEvents,
            deliveries.size,
            "Each outbox event must be published exactly once, but ${deliveries.size} deliveries arrived for " +
                "$totalEvents events (${deliveries.size - distinctDelivered.size} duplicate deliveries).",
        )
        assertEquals(
            0L,
            outboxEventRepository.countByStatus("PENDING"),
            "Every outbox row must end up PUBLISHED.",
        )

        // ---- Part 2: consumer idempotency and ordering.
        consumer.handle(OrderEvent("evt-1", "order-X", "PAID", 1))
        consumer.handle(OrderEvent("evt-2", "order-X", "CANCELLED", 2))
        consumer.handle(OrderEvent("evt-2", "order-X", "CANCELLED", 2)) // duplicate delivery
        consumer.handle(OrderEvent("evt-1", "order-X", "PAID", 1))      // re-delivery of the older event
        consumer.handle(OrderEvent("evt-old", "order-X", "PAID", 1))    // new eventId, same stale sequence

        val orderX = projectedOrderRepository.findById("order-X").orElseThrow()
        assertEquals(
            "CANCELLED",
            orderX.status,
            "A late PAID event regressed order-X back to PAID after it had been CANCELLED.",
        )
        assertEquals(2L, orderX.lastSequence, "order-X must stay at the last applied sequence (2).")
        val effectsX = orderSideEffectRepository.findAllByOrderId("order-X")
        assertEquals(
            2,
            effectsX.size,
            "Expected exactly two side effects for order-X (one PAYMENT_CAPTURED, one CANCELLATION_NOTICE), " +
                "but got ${effectsX.map { it.effectType }}.",
        )
        assertEquals(
            setOf("PAYMENT_CAPTURED", "CANCELLATION_NOTICE"),
            effectsX.map { it.effectType }.toSet(),
            "Side effect types for order-X are wrong: ${effectsX.map { it.effectType }}.",
        )

        // Out-of-order: the newer CANCELLED event arrives before the older PAID event.
        consumer.handle(OrderEvent("evt-y2", "order-Y", "CANCELLED", 2))
        consumer.handle(OrderEvent("evt-y1", "order-Y", "PAID", 1))
        consumer.handle(OrderEvent("evt-y2", "order-Y", "CANCELLED", 2))

        val orderY = projectedOrderRepository.findById("order-Y").orElseThrow()
        assertEquals(
            "CANCELLED",
            orderY.status,
            "A PAID event older than the already-applied CANCELLED event (sequence 2) must be ignored.",
        )
        assertEquals(2L, orderY.lastSequence, "order-Y must keep sequence 2.")
        val effectsY = orderSideEffectRepository.findAllByOrderId("order-Y")
        assertEquals(
            1,
            effectsY.size,
            "Expected exactly one side effect for order-Y (CANCELLATION_NOTICE), but got ${effectsY.map { it.effectType }}.",
        )
        assertEquals("CANCELLATION_NOTICE", effectsY.single().effectType)
    }

    private fun summarize(failures: Collection<Throwable>): String =
        failures.take(3).joinToString("; ") { "${it.javaClass.simpleName}: ${it.message}" }
}
