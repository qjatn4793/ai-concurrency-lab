package com.lab.concurrency.scenario7

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.joinAll
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import java.util.concurrent.ConcurrentLinkedQueue

/**
 * Scenario 7 invariant:
 * 200 concurrent coroutines each incrementing the "hits" key 5 times must
 * produce a final count of 1000 with no exceptions.
 */
@SpringBootTest
class CoroutineStatsConcurrencyTest {

    @Autowired
    private lateinit var coroutineStatsService: CoroutineStatsService

    @BeforeEach
    fun cleanUp() {
        coroutineStatsService.clear()
    }

    @Test
    fun `200 concurrent coroutines each incrementing hits 5 times must produce 1000`() = runBlocking {
        val coroutineCount = 200
        val incrementsPerCoroutine = 5
        val expected = coroutineCount * incrementsPerCoroutine
        val key = "hits"

        val failures = ConcurrentLinkedQueue<Throwable>()
        val start = CompletableDeferred<Unit>()

        val jobs = (1..coroutineCount).map {
            launch(Dispatchers.Default) {
                start.await()
                try {
                    repeat(incrementsPerCoroutine) {
                        coroutineStatsService.recordHit(key)
                    }
                } catch (t: Throwable) {
                    failures.add(t)
                }
            }
        }

        start.complete(Unit)
        jobs.joinAll()

        val actual = coroutineStatsService.count(key)

        assertTrue(
            failures.isEmpty(),
            "Expected every increment to succeed, but ${failures.size} failed: ${summarize(failures)}",
        )
        assertEquals(
            expected,
            actual,
            "Expected $key to be $expected after $coroutineCount concurrent coroutines x " +
                "$incrementsPerCoroutine increments, but it was $actual.",
        )
    }

    private fun summarize(failures: Collection<Throwable>): String =
        failures.take(3).joinToString("; ") { "${it.javaClass.simpleName}: ${it.message}" }
}
