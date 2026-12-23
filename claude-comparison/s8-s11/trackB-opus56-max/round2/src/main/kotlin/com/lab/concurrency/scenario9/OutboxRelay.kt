package com.lab.concurrency.scenario9

import com.lab.concurrency.support.DatabaseClock
import com.lab.concurrency.support.retryTransient
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Service
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.transaction.TransactionDefinition
import org.springframework.transaction.support.TransactionTemplate
import java.util.concurrent.TimeUnit

/**
 * Scenario 9 — outbox relay. Several instances of this class run at the same time.
 *
 * Claiming is one short transaction; publishing happens after it, without a transaction or a row lock.
 * Delivery is at-least-once: a relay that dies between publishing and marking causes a second delivery
 * with the same eventId, which the idempotent consumer absorbs.
 */
@Service
class OutboxRelay(
    private val outboxEventRepository: OutboxEventRepository,
    private val publisher: RecordingEventPublisher,
    private val clock: DatabaseClock,
    transactionManager: PlatformTransactionManager,
) {

    private val log = LoggerFactory.getLogger(OutboxRelay::class.java)

    private val claimTransaction = TransactionTemplate(transactionManager).apply {
        propagationBehavior = TransactionDefinition.PROPAGATION_REQUIRES_NEW
    }

    /**
     * Claims a batch of outbox rows and publishes them to the broker.
     * Returns the number of rows published in this pass.
     */
    fun relayOnce(relayId: String, batchSize: Int = 5): Int {
        // Measured from before the claim, so this relay gives up its lease early rather than late.
        val startedAt = System.nanoTime()
        var published = 0
        for (outbox in claimBatch(relayId, batchSize)) {
            val elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt)
            // Too close to the end of the lease (GC pause, slow broker): whoever reclaims the rest sends it.
            if (elapsedMillis > PUBLISH_WINDOW_MILLIS) break
            if (publish(outbox, relayId)) published++
        }
        return published
    }

    private fun claimBatch(relayId: String, batchSize: Int): List<OutboxEvent> {
        val claimed = claimTransaction.execute {
            val now = clock.nowMillis()
            val rows = outboxEventRepository.findAllById(outboxEventRepository.lockClaimableIds(now, batchSize))
            for (row in rows) {
                row.status = PROCESSING
                row.leaseOwner = relayId
                row.leaseUntil = now + LEASE_MILLIS
            }
            rows.sortedBy { it.id }
        }
        return claimed ?: emptyList()
    }

    private fun publish(outbox: OutboxEvent, relayId: String): Boolean {
        try {
            publisher.publish(outbox.toEvent(), relayId)
            val marked = retryTransient {
                outboxEventRepository.markPublished(
                    outbox.id!!,
                    relayId,
                    outbox.leaseUntil!!,
                    System.currentTimeMillis(),
                )
            }
            if (marked == 0) {
                log.warn("Lease on event {} ran out while publishing; it may be delivered twice", outbox.eventId)
            }
            return true
        } catch (e: InterruptedException) {
            throw e
        } catch (e: Exception) {
            // Nobody can tell whether it was delivered. The row stays PROCESSING and is sent again once the
            // lease ends, which also keeps a broken event from being retried in a hot loop.
            log.warn("Event {} will be sent again after its lease ends", outbox.eventId, e)
            return false
        }
    }

    companion object {
        private const val PROCESSING = "PROCESSING"

        /** A crashed relay blocks its rows for this long. */
        const val LEASE_MILLIS = 30_000L

        /** Publishing stops here, well before the lease ends. */
        private const val PUBLISH_WINDOW_MILLIS = 20_000L
    }
}
