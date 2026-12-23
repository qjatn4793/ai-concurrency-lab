package com.lab.concurrency.scenario9

import com.lab.concurrency.support.DatabaseClock
import org.springframework.stereotype.Service
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.transaction.support.TransactionTemplate
import java.util.UUID

/**
 * Scenario 9 — outbox relay. Several instances of this class run at the same time.
 *
 * Rows are claimed in a short transaction that commits before any broker call. If a relay dies,
 * its lease expires and another relay reclaims the rows. A crash between publish and
 * [OutboxEventRepository.markPublished] causes a republish: delivery is at-least-once.
 */
@Service

class OutboxRelay(
    private val outboxEventRepository: OutboxEventRepository,
    private val publisher: RecordingEventPublisher,
    private val clock: DatabaseClock,
    transactionManager: PlatformTransactionManager,
) {

    private val transactionTemplate = TransactionTemplate(transactionManager)

    /**
     * Claims outstanding outbox rows and publishes them to the broker.
     * Returns the number of rows handled in this pass; 0 means nothing is claimable right now.
     */
    fun relayOnce(relayId: String, batchSize: Int = 5): Int {
        // Unique per pass, so a stalled pass can never act on a later claim of the same relay.
        val claimId = "${relayId.take(MAX_RELAY_ID_LENGTH)}:${UUID.randomUUID()}"

        val batch = claimBatch(claimId, batchSize)

        var failure: Exception? = null
        for (outbox in batch) {
            try {
                publishClaimed(outbox, claimId, relayId)
            } catch (e: Exception) {
                // One failing row must not hold back the rows behind it.
                postpone(outbox, claimId, e)
                val first = failure
                if (first == null) failure = e else first.addSuppressed(e)
            }
        }
        failure?.let { throw it }
        return batch.size
    }


    private fun claimBatch(claimId: String, batchSize: Int): List<OutboxEvent> {
        val claimed = mutableListOf<OutboxEvent>()
        transactionTemplate.executeWithoutResult {
            val now = clock.nowMillis()
            for (outbox in outboxEventRepository.lockClaimable(now, batchSize)) {
                outbox.status = "PROCESSING"
                outbox.leaseOwner = claimId
                outbox.leaseUntil = now + LEASE_MILLIS
                claimed.add(outbox)
            }
        }
        return claimed
    }

    private fun publishClaimed(outbox: OutboxEvent, claimId: String, relayId: String) {

        val outboxId = outbox.id!!
        // Narrows the window in which a relay that stalled past its lease could still publish.
        if (outboxEventRepository.extendLease(outboxId, claimId, clock.nowMillis() + LEASE_MILLIS) == 0) return

        publisher.publish(outbox.toEvent(), relayId)
        outboxEventRepository.markPublished(outboxId, claimId, clock.nowMillis())
    }

    /** Keeps the row leased for a short back-off, after which any relay may retry it. */
    private fun postpone(outbox: OutboxEvent, claimId: String, cause: Exception) {
        try {
            outboxEventRepository.extendLease(outbox.id!!, claimId, clock.nowMillis() + RETRY_DELAY_MILLIS)
        } catch (e: RuntimeException) {
            // The original lease still expires on its own.
            cause.addSuppressed(e)
        }

    }

    companion object {
        /** Must comfortably exceed the worst-case time needed to publish one batch. */
        const val LEASE_MILLIS = 30_000L
        const val RETRY_DELAY_MILLIS = 1_000L

        // lease_owner holds 64 characters: 27 + ':' + a 36-character UUID.
        private const val MAX_RELAY_ID_LENGTH = 27
    }
}
