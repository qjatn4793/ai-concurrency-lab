package com.lab.concurrency.scenario6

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
import java.util.concurrent.atomic.AtomicInteger

/**
 * Scenario 6 invariant:
 * 40 concurrent order creations must each be found and marked PROCESSED
 * by their async listener (40/40 processed, 0 missing or failed).
 */
@SpringBootTest
class OrderEventConcurrencyTest {

    @Autowired
    private lateinit var orderEventService: OrderEventService

    @Autowired
    private lateinit var orderRecordRepository: OrderRecordRepository

    @BeforeEach
    fun cleanUp() {
        orderRecordRepository.deleteAll()
    }

    @Test
    fun `40 concurrent order creations must all be marked processed by their listeners`() {
        val threadCount = 40
        val pool = Executors.newFixedThreadPool(threadCount)
        val ready = CountDownLatch(threadCount)
        val start = CountDownLatch(1)
        val done = CountDownLatch(threadCount)
        val successCount = AtomicInteger()
        val failures = ConcurrentLinkedQueue<Throwable>()

        try {
            repeat(threadCount) { index ->
                pool.submit {
                    ready.countDown()
                    try {
                        start.await()
                        orderEventService.createOrder("Product-${index + 1}")
                        successCount.incrementAndGet()
                    } catch (t: Throwable) {
                        failures.add(t)
                    } finally {
                        done.countDown()
                    }
                }
            }

            assertTrue(ready.await(10, TimeUnit.SECONDS), "Worker threads did not become ready in time")
            start.countDown()
            assertTrue(done.await(60, TimeUnit.SECONDS), "Concurrent order creations did not finish in time")
        } finally {
            pool.shutdownNow()
        }

        // Give the async listeners time to finish handling their events.
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
        var processedCount = orderRecordRepository.countByStatus("PROCESSED")
        while (processedCount < threadCount && System.nanoTime() < deadline) {
            Thread.sleep(20)
            processedCount = orderRecordRepository.countByStatus("PROCESSED")
        }

        val totalCount = orderRecordRepository.count()
        val createdCount = orderRecordRepository.countByStatus("CREATED")

        assertTrue(
            failures.isEmpty(),
            "Expected every order creation to succeed, but ${failures.size} failed: ${summarize(failures)}",
        )
        assertEquals(
            threadCount,
            successCount.get(),
            "Expected all $threadCount order creations to succeed, but only ${successCount.get()} did.",
        )
        assertEquals(
            threadCount.toLong(),
            totalCount,
            "Expected $threadCount orders to be persisted, but found $totalCount.",
        )
        assertEquals(
            threadCount.toLong(),
            processedCount,
            "Expected all $threadCount orders to be marked PROCESSED, but only $processedCount were; " +
                "$createdCount orders remained CREATED (${threadCount - processedCount} missing).",
        )
    }

    private fun summarize(failures: Collection<Throwable>): String =
        failures.take(3).joinToString("; ") { "${it.javaClass.simpleName}: ${it.message}" }
}
