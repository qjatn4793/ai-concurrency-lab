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
 * Both operations are idempotent per Idempotency-Key.
 */
@Service
class PointsService(
    private val pointsAccountRepository: PointsAccountRepository,
    private val pointsLedgerRepository: PointsLedgerRepository,
    private val transactionManager: PlatformTransactionManager,
    private val sagaStepGuard: SagaStepGuard,
) {

    /**
     * Grants points in an independent (REQUIRES_NEW) transaction.
     *
     * When [failAfterCommit] is true the transaction is committed first and the caller then
     * receives a timeout — mirroring a downstream call that succeeded server-side but timed out
     * on the wire. The grant is therefore already persisted when this method throws.
     */
    fun grant(idempotencyKey: String, userId: Long, points: Long, failAfterCommit: Boolean) {
        try {
            applyGrant(idempotencyKey, userId, points)
        } catch (e: DataIntegrityViolationException) {
            // A concurrent grant created the same account first, and our attempt was rolled back as a
            // whole. The second pass sees the committed row.
            applyGrant(idempotencyKey, userId, points)
        }

        if (failAfterCommit) {
            throw PointsGrantTimeoutException(
                "Points grant for $idempotencyKey timed out after the grant was committed"
            )
        }
    }

    private fun applyGrant(idempotencyKey: String, userId: Long, points: Long) {
        val template = TransactionTemplate(transactionManager).apply {
            propagationBehavior = TransactionDefinition.PROPAGATION_REQUIRES_NEW
        }
        template.executeWithoutResult {
            // Also keeps a late grant from slipping in after the compensation has started.
            sagaStepGuard.enter(idempotencyKey, SAGA_IN_PROGRESS)
            if (pointsLedgerRepository.findByIdempotencyKeyAndEntryType(idempotencyKey, GRANT) != null) {
                return@executeWithoutResult
            }

            if (pointsAccountRepository.addBalance(userId, points) == 0) {
                pointsAccountRepository.insertAccount(userId, points)
            }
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

    /**
     * Reverses the grant exactly as the ledger recorded it. [userId] and [points] come from the caller,
     * who may be resuming somebody else's saga, so they are not trusted for the undo.
     */
    @Transactional
    fun revoke(idempotencyKey: String, userId: Long, points: Long) {
        sagaStepGuard.enter(idempotencyKey, SAGA_COMPENSATING)

        // A timeout does not tell whether the grant was committed; the ledger does.
        val granted = pointsLedgerRepository.findByIdempotencyKeyAndEntryType(idempotencyKey, GRANT) ?: return
        if (pointsLedgerRepository.findByIdempotencyKeyAndEntryType(idempotencyKey, REVOKE) != null) return

        if (pointsAccountRepository.addBalance(granted.userId, -granted.amount) == 0) {
            throw NoSuchElementException("Points account not found: ${granted.userId}")
        }
        pointsLedgerRepository.save(
            PointsLedger(
                idempotencyKey = idempotencyKey,
                userId = granted.userId,
                entryType = REVOKE,
                amount = granted.amount,
            )
        )
    }

    companion object {
        const val GRANT = "GRANT"
        const val REVOKE = "REVOKE"
    }
}
