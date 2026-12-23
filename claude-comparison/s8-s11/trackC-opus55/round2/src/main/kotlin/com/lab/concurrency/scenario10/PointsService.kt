package com.lab.concurrency.scenario10

import org.springframework.stereotype.Service
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.transaction.TransactionDefinition
import org.springframework.transaction.annotation.Transactional
import org.springframework.transaction.support.TransactionTemplate

class PointsGrantTimeoutException(message: String) : RuntimeException(message)

/**
 * Scenario 10 — saga step 3: grant points (and its compensation, revoke).
 * The account row is locked before the ledger is checked, so grant/revoke are idempotent and
 * free of lost updates. Revoke uses the recorded GRANT entry as the source of truth.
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
    fun grant(idempotencyKey: String, userId: Long, points: Long, failAfterCommit: Boolean) =
        grant(idempotencyKey, userId, points, failAfterCommit) {}

    /**
     * Same as [grant], but runs [fence] first inside the grant's own transaction, so a caller
     * that lost ownership of the saga can never commit a grant.
     */
    fun grant(idempotencyKey: String, userId: Long, points: Long, failAfterCommit: Boolean, fence: () -> Unit) {
        val template = TransactionTemplate(transactionManager).apply {
            propagationBehavior = TransactionDefinition.PROPAGATION_REQUIRES_NEW
        }
        template.executeWithoutResult {
            fence()
            val account = pointsAccountRepository.findByIdForUpdate(userId).orElseGet {
                pointsAccountRepository.saveAndFlush(PointsAccount(userId = userId, balance = 0))
            }
            if (!pointsLedgerRepository.existsByIdempotencyKeyAndEntryType(idempotencyKey, GRANT)) {
                account.balance += points
                pointsAccountRepository.save(account)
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

    /** Compensation driven by the ledger: no-op if no grant committed or it was already revoked. */
    @Transactional
    fun revoke(idempotencyKey: String, userId: Long, points: Long) {
        require(points >= 0) { "points must not be negative" }
        val granted = pointsLedgerRepository.findAllByIdempotencyKey(idempotencyKey)
            .firstOrNull { it.entryType == GRANT } ?: return

        val account = pointsAccountRepository.findByIdForUpdate(granted.userId)
            .orElseThrow { NoSuchElementException("Points account not found: ${granted.userId}") }
        if (pointsLedgerRepository.existsByIdempotencyKeyAndEntryType(idempotencyKey, REVOKE)) return

        account.balance -= granted.amount
        pointsAccountRepository.save(account)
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
