package com.lab.concurrency.scenario1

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
 * Scenario 1 invariant:
 * 100 concurrent single-unit deductions from a stock of 100 must leave exactly 0.
 */
@SpringBootTest
class StockServiceConcurrencyTest {

    @Autowired
    private lateinit var stockService: StockService

    @Autowired
    private lateinit var stockRepository: StockRepository

    @BeforeEach
    fun cleanUp() {
        stockRepository.deleteAll()
    }

    @Test
    fun `100 concurrent single-unit deductions must leave zero stock`() {
        val threadCount = 100
        val initialQuantity = threadCount
        val stock = stockRepository.save(
            Stock(productName = "Mechanical Keyboard", quantity = initialQuantity)
        )
        val stockId = stock.id!!

        val pool = Executors.newFixedThreadPool(threadCount)
        val ready = CountDownLatch(threadCount)
        val start = CountDownLatch(1)
        val done = CountDownLatch(threadCount)
        val failures = ConcurrentLinkedQueue<Throwable>()

        try {
            repeat(threadCount) {
                pool.submit {
                    ready.countDown()
                    try {
                        start.await()
                        stockService.deduct(stockId, 1)
                    } catch (t: Throwable) {
                        failures.add(t)
                    } finally {
                        done.countDown()
                    }
                }
            }

            assertTrue(ready.await(10, TimeUnit.SECONDS), "Worker threads did not become ready in time")
            start.countDown()
            assertTrue(done.await(60, TimeUnit.SECONDS), "Concurrent deductions did not finish in time")
        } finally {
            pool.shutdownNow()
        }

        val remaining = stockRepository.findById(stockId).orElseThrow().quantity

        assertTrue(
            failures.isEmpty(),
            "Expected every deduction to succeed, but ${failures.size} failed: ${summarize(failures)}",
        )
        assertEquals(
            0,
            remaining,
            "Expected remaining stock to be 0 after $threadCount concurrent deductions of 1, " +
                "but it was $remaining. " +
                "${threadCount - remaining} units were sold but never deducted (lost update).",
        )
    }

    private fun summarize(failures: Collection<Throwable>): String =
        failures.take(3).joinToString("; ") { "${it.javaClass.simpleName}: ${it.message}" }
}
