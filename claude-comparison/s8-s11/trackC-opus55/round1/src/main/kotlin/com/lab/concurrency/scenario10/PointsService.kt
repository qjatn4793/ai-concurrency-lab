package com.lab.concurrency.scenario10

import org.springframework.stereotype.Service
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.transaction.TransactionDefinition
import org.springframework.transaction.annotation.Transactional
import org.springframework.transaction.support.TransactionTemplate

class PointsGrantTimeoutException(message: String) : RuntimeException(message)

/**
 * Scenario 10 — saga step 3: grant points (and its compensation, revoke).
 * The account row is locked before the ledger is checked, so grant/revoke are idempotent
 * and free of lost updates.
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
        val template = TransactionTemplate(transactionManager).apply {
            propagationBehavior = TransactionDefinition.PROPAGATION_REQUIRES_NEW
        }
        template.executeWithoutResult {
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

    /**
     * Compensation. Decides from the ledger (the source of truth), not from the caller's view of
     * whether the grant "failed": no-op if no grant was committed or it was already revoked.
     */
    @Transactional
    fun revoke(idempotencyKey: String, userId: Long, points: Long) {
        if (!pointsLedgerRepository.existsByIdempotencyKeyAndEntryType(idempotencyKey, GRANT)) return

        val account = pointsAccountRepository.findByIdForUpdate(userId)
            .orElseThrow { NoSuchElementException("Points account not found: $userId") }
        if (pointsLedgerRepository.existsByIdempotencyKeyAndEntryType(idempotencyKey, REVOKE)) return

        account.balance -= points
        pointsAccountRepository.save(account)
        pointsLedgerRepository.save(
            PointsLedger(
                idempotencyKey = idempotencyKey,
                userId = userId,
                entryType = REVOKE,
                amount = points,
            )
        )
    }

    companion object {
        const val GRANT = "GRANT"
        const val REVOKE = "REVOKE"
    }
}
