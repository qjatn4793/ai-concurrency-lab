package com.lab.concurrency.scenario7

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.withContext
import org.springframework.stereotype.Service

/**
 * Scenario 7 — in-memory page-hit statistics.
 */
@Service
class CoroutineStatsService {

    private val counts: MutableMap<String, Int> = HashMap()

    suspend fun recordHit(key: String) {
        withContext(Dispatchers.Default) {
            val current = counts[key] ?: 0

            // Simulates the latency of forwarding the metric to the stats collector.
            delay(1)

            counts[key] = current + 1
        }
    }

    fun count(key: String): Int = counts[key] ?: 0

    fun clear() {
        counts.clear()
    }
}
