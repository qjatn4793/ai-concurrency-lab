package com.lab.concurrency.scenario4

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
 * Scenario 4 invariant:
 * Concurrent transfers in both directions (A -> B and B -> A) must all complete without
 * deadlocking, and the total balance must be conserved.
 */
@SpringBootTest
class TransferServiceConcurrencyTest {

    @Autowired
    private lateinit var transferService: TransferService

    @Autowired
    private lateinit var accountRepository: AccountRepository

    @BeforeEach
    fun cleanUp() {
        accountRepository.deleteAll()
    }

    @Test
    fun `concurrent bidirectional transfers must not deadlock and must conserve the balance`() {
        val initialBalance = 100_000L
        val transferAmount = 1_000L
        val threadsPerDirection = 30
        val threadCount = threadsPerDirection * 2

        val accountA = accountRepository.save(Account(ownerName = "Account A", balance = initialBalance))
        val accountB = accountRepository.save(Account(ownerName = "Account B", balance = initialBalance))
        val idA = accountA.id!!
        val idB = accountB.id!!

        val pool = Executors.newFixedThreadPool(threadCount)
        val ready = CountDownLatch(threadCount)
        val start = CountDownLatch(1)
        val done = CountDownLatch(threadCount)
        val successCount = AtomicInteger()
        val failures = ConcurrentLinkedQueue<Throwable>()

        try {
            repeat(threadCount) { index ->
                val (fromId, toId) = if (index % 2 == 0) idA to idB else idB to idA
                pool.submit {
                    ready.countDown()
                    try {
                        start.await()
                        transferService.transfer(fromId, toId, transferAmount)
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
            assertTrue(done.await(120, TimeUnit.SECONDS), "Concurrent transfers did not finish in time")
        } finally {
            pool.shutdownNow()
        }

        val finalA = accountRepository.findById(idA).orElseThrow().balance
        val finalB = accountRepository.findById(idB).orElseThrow().balance

        assertTrue(
            failures.isEmpty(),
            "Expected every transfer to succeed, but ${failures.size} failed: ${summarize(failures)}",
        )
        assertEquals(
            threadCount,
            successCount.get(),
            "Expected all $threadCount transfers to succeed, but only ${successCount.get()} did.",
        )
        assertEquals(
            initialBalance * 2,
            finalA + finalB,
            "Total balance must be conserved: A=$finalA, B=$finalB",
        )
        assertEquals(
            initialBalance,
            finalA,
            "Equal transfers in both directions must leave Account A at $initialBalance, but it was $finalA",
        )
        assertEquals(
            initialBalance,
            finalB,
            "Equal transfers in both directions must leave Account B at $initialBalance, but it was $finalB",
        )
    }

    private fun summarize(failures: Collection<Throwable>): String =
        failures.take(3).joinToString("; ") { "${it.javaClass.simpleName}: ${it.message}" }
}
