package com.lab.concurrency.scenario9

import com.lab.concurrency.support.DbClock
import org.springframework.dao.TransientDataAccessException
import org.springframework.data.domain.PageRequest
import org.springframework.stereotype.Service

/**
 * Scenario 9 — outbox relay. Several instances of this class run at the same time.
 *
 * - Lease expiry is judged by the database clock, never by the relay's own clock.
 * - Each claim bumps claimVersion; publish/mark are fenced by that version.
 * - Candidates are over-fetched and shuffled so concurrent relays rarely fight for the same rows.
 * - Publishing is at-least-once (crash between publish and mark => re-publish after lease expiry);
 *   the consumer de-duplicates by eventId/sequence.
 */
@Service
class OutboxRelay(
    private val outboxEventRepository: OutboxEventRepository,
    private val publisher: RecordingEventPublisher,
    private val dbClock: DbClock,
) {

    /**
     * Polls claimable outbox rows and publishes the ones this relay wins.
     * Returns the number of rows handled (claimed and published) in this pass.
     */
    fun relayOnce(relayId: String, batchSize: Int = 5): Int {
        val limit = batchSize.coerceAtLeast(1)
        val now = dbClock.nowMillis()
        outboxEventRepository.buryExhausted(now, MAX_ATTEMPTS)

        val window = outboxEventRepository.findClaimable(
            now,
            MAX_ATTEMPTS,
            PageRequest.of(0, (limit * OVERFETCH_FACTOR).coerceAtMost(MAX_WINDOW)),
        ).shuffled()

        var handled = 0
        for (candidate in window) {
            if (handled >= limit) break
            val id = candidate.id ?: continue

            val claimed = try {
                outboxEventRepository.claim(
                    id = id,
                    owner = relayId,
                    expectedVersion = candidate.claimVersion,
                    leaseUntil = now + LEASE_MILLIS,
                    now = now,
                    maxAttempts = MAX_ATTEMPTS,
                )
            } catch (e: TransientDataAccessException) {
                0 // lock contention with another relay: treat as lost
            }
            if (claimed == 0) continue
            val leaseVersion = candidate.claimVersion + 1

            try {
                publisher.publish(candidate.toEvent(), relayId)
            } catch (e: RuntimeException) {
                val reason = "${e.javaClass.simpleName}: ${e.message}".take(255)
                outboxEventRepository.releaseForRetry(id, leaseVersion, reason, MAX_ATTEMPTS)
                outboxEventRepository.markDead(id, leaseVersion, reason, MAX_ATTEMPTS)
                continue
            }

            // 0 = our lease was taken over (we were too slow); the duplicate is absorbed downstream.
            outboxEventRepository.markPublished(id, leaseVersion, System.currentTimeMillis())
            handled++
        }
        return handled
    }

    companion object {
        const val LEASE_MILLIS = 30_000L
        const val MAX_ATTEMPTS = 10
        private const val OVERFETCH_FACTOR = 4
        private const val MAX_WINDOW = 200
    }
}
