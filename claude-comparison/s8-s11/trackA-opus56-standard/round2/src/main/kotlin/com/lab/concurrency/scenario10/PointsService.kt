package com.lab.concurrency.scenario10

import org.springframework.dao.DataIntegrityViolationException
import org.springframework.stereotype.Service
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.transaction.TransactionDefinition
import org.springframework.transaction.annotation.Transactional
import org.springframework.transaction.support.TransactionTemplate

class PointsGrantTimeoutException(message: String) : RuntimeException(message)

/**
 * Scenario 10 — saga step 3: grant points (and its compensation, revoke).
 * Both directions are idempotent per Idempotency-Key, so a resumed saga can call them again.
 */
@Service
class PointsService(
    private val pointsAccountRepository: PointsAccountRepository,
    private val pointsLedgerRepository: PointsLedgerRepository,
    private val transactionManager: PlatformTransactionManager,
) {

    /**
     * Grants points in an independent (REQUIRES_NEW) transaction.
     *
     * When [failAfterCommit] is true the transaction is committed first and the caller then
     * receives a timeout — mirroring a downstream call that succeeded server-side but timed out
     * on the wire. The grant is therefore already persisted when this method throws.
     */
    fun grant(idempotencyKey: String, userId: Long, points: Long, failAfterCommit: Boolean) {
        grantFenced(idempotencyKey, userId, points, failAfterCommit) {}
    }

    /**
     * Same as [grant], but runs [fence] first inside the granting transaction. When [fence]
     * throws, nothing is granted.
     */
    fun grantFenced(
        idempotencyKey: String,
        userId: Long,
        points: Long,
        failAfterCommit: Boolean,
        fence: () -> Unit,
    ) {
        ensureAccountExists(userId)

        val template = TransactionTemplate(transactionManager).apply {
            propagationBehavior = TransactionDefinition.PROPAGATION_REQUIRES_NEW
        }
        template.executeWithoutResult {
            fence()
            val alreadyGranted = pointsLedgerRepository.findAllByIdempotencyKey(idempotencyKey)
                .any { it.entryType == GRANT }
            if (!alreadyGranted) {
                // Atomic increment: concurrent grants to the same user cannot lose updates.
                val updated = pointsAccountRepository.addToBalance(userId, points)
                check(updated == 1) { "Points account not found: $userId" }
                pointsLedgerRepository.save(
                    PointsLedger(
                        idempotencyKey = idempotencyKey,
                        userId = userId,
                        entryType = GRANT,
                        amount = points,
                    )
                )
            }
        }

        if (failAfterCommit) {
            throw PointsGrantTimeoutException(
                "Points grant for $idempotencyKey timed out after the grant was committed"
            )
        }
    }

    /**
     * Revokes a committed grant. A timeout does not tell the caller whether the grant was
     * committed, so the ledger decides: no GRANT entry, or already revoked, means no-op.
     */
    @Transactional
    fun revoke(idempotencyKey: String, userId: Long, points: Long) {
        val entries = pointsLedgerRepository.findAllByIdempotencyKey(idempotencyKey)
        if (entries.none { it.entryType == GRANT } || entries.any { it.entryType == REVOKE }) return

        if (pointsAccountRepository.addToBalance(userId, -points) == 0) {
            throw NoSuchElementException("Points account not found: $userId")
        }
        pointsLedgerRepository.save(
            PointsLedger(
                idempotencyKey = idempotencyKey,
                userId = userId,
                entryType = REVOKE,
                amount = points,
            )
        )
    }

    private fun ensureAccountExists(userId: Long) {
        if (pointsAccountRepository.existsById(userId)) return
        try {
            pointsAccountRepository.insertEmpty(userId)
        } catch (e: DataIntegrityViolationException) {
            // Losing the insert race is fine; any other integrity error is not.
            if (!pointsAccountRepository.existsById(userId)) throw e
        }
    }

    companion object {
        const val GRANT = "GRANT"
        const val REVOKE = "REVOKE"
    }
}
