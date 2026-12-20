package com.lab.concurrency.scenario3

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
 * Scenario 3 invariant:
 * Using 100 points x 100 concurrent requests from a 10,000 point balance must leave 0.
 */
@SpringBootTest
class PointLockServiceConcurrencyTest {

    @Autowired
    private lateinit var pointLockService: PointLockService

    @Autowired
    private lateinit var pointAccountRepository: PointAccountRepository

    @BeforeEach
    fun cleanUp() {
        pointAccountRepository.deleteAll()
    }

    @Test
    fun `100 concurrent point usages must deduct the full balance`() {
        val threadCount = 100
        val pointPerRequest = 100L
        val userId = 7L
        val account = pointAccountRepository.save(
            PointAccount(userId = userId, balance = threadCount * pointPerRequest)
        )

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
                        pointLockService.usePoint(userId, pointPerRequest)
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
            assertTrue(done.await(60, TimeUnit.SECONDS), "Concurrent point usages did not finish in time")
        } finally {
            pool.shutdownNow()
        }

        val remaining = pointAccountRepository.findById(account.id!!).orElseThrow().balance

        assertTrue(
            failures.isEmpty(),
            "Expected every point usage to succeed, but ${failures.size} failed: ${summarize(failures)}",
        )
        assertEquals(
            threadCount,
            successCount.get(),
            "Expected all $threadCount point usages to succeed, but only ${successCount.get()} did.",
        )
        assertEquals(
            0L,
            remaining,
            "Expected remaining balance to be 0 after $threadCount concurrent usages of $pointPerRequest points, " +
                "but it was $remaining.",
        )
    }

    private fun summarize(failures: Collection<Throwable>): String =
        failures.take(3).joinToString("; ") { "${it.javaClass.simpleName}: ${it.message}" }
}
