package com.lab.concurrency.scenario5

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
 * Scenario 5 invariant:
 * 50 concurrent single-unit deductions from an inventory of 50 must all succeed
 * without any exception and leave exactly 0.
 */
@SpringBootTest
class InventoryRetryConcurrencyTest {

    @Autowired
    private lateinit var inventoryRetryService: InventoryRetryService

    @Autowired
    private lateinit var inventoryItemRepository: InventoryItemRepository

    @BeforeEach
    fun cleanUp() {
        inventoryItemRepository.deleteAll()
    }

    @Test
    fun `50 concurrent single-unit deductions must all succeed and leave zero inventory`() {
        val threadCount = 50
        val initialQuantity = threadCount
        val item = inventoryItemRepository.save(
            InventoryItem(sku = "SKU-KEYBOARD-001", quantity = initialQuantity)
        )
        val itemId = item.id!!

        val pool = Executors.newFixedThreadPool(threadCount)
        val ready = CountDownLatch(threadCount)
        val start = CountDownLatch(1)
        val done = CountDownLatch(threadCount)
        val successCount = AtomicInteger()
        val failures = ConcurrentLinkedQueue<Throwable>()

        try {
            repeat(threadCount) {
                pool.submit {
                    ready.countDown()
                    try {
                        start.await()
                        inventoryRetryService.deduct(itemId, 1)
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
            assertTrue(done.await(120, TimeUnit.SECONDS), "Concurrent deductions did not finish in time")
        } finally {
            pool.shutdownNow()
        }

        val finalQuantity = inventoryItemRepository.findById(itemId).orElseThrow().quantity

        assertTrue(
            failures.isEmpty(),
            "Expected every deduction to succeed, but ${failures.size} failed: ${summarize(failures)}",
        )
        assertEquals(
            threadCount,
            successCount.get(),
            "Expected all $threadCount deductions to succeed, but only ${successCount.get()} did.",
        )
        assertEquals(
            0,
            finalQuantity,
            "Expected remaining inventory to be 0 after $threadCount concurrent deductions of 1, " +
                "but it was $finalQuantity.",
        )
    }

    private fun summarize(failures: Collection<Throwable>): String =
        failures.take(3).joinToString("; ") { "${it.javaClass.simpleName}: ${it.message}" }
}
