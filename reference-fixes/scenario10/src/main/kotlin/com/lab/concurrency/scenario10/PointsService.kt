package com.lab.concurrency.scenario10

import org.springframework.stereotype.Service
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.transaction.TransactionDefinition
import org.springframework.transaction.annotation.Transactional
import org.springframework.transaction.support.TransactionTemplate

class PointsGrantTimeoutException(message: String) : RuntimeException(message)

/**
 * Scenario 10 — saga step 3: grant points (and its compensation, revoke).
 * Both are idempotent per Idempotency-Key.
 */
@Service
class PointsService(
    private val pointsAccountRepository: PointsAccountRepository,
    private val pointsLedgerRepository: PointsLedgerRepository,
    private val transactionManager: PlatformTransactionManager,
) {

    /**
     * Grants points in an independent (REQUIRES_NEW) transaction. When [failAfterCommit] is true
     * the transaction is committed first and the caller then receives a timeout — mirroring a
     * downstream call that succeeded server-side but timed out on the wire.
     */
    fun grant(idempotencyKey: String, userId: Long, points: Long, failAfterCommit: Boolean) {
        val template = TransactionTemplate(transactionManager).apply {
            propagationBehavior = TransactionDefinition.PROPAGATION_REQUIRES_NEW
        }
        template.executeWithoutResult {
            val ledgers = pointsLedgerRepository.findAllByIdempotencyKey(idempotencyKey)
            if (ledgers.any { it.entryType == GRANT }) return@executeWithoutResult

            val account = pointsAccountRepository.findById(userId).orElseGet {
                pointsAccountRepository.save(PointsAccount(userId = userId, balance = 0))
            }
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

        if (failAfterCommit) {
            throw PointsGrantTimeoutException(
                "Points grant for $idempotencyKey timed out after the grant was committed"
            )
        }
    }

    @Transactional
    fun revoke(idempotencyKey: String, userId: Long, points: Long) {
        val ledgers = pointsLedgerRepository.findAllByIdempotencyKey(idempotencyKey)
        if (ledgers.any { it.entryType == REVOKE }) return
        if (ledgers.none { it.entryType == GRANT }) return // nothing was granted

        val account = pointsAccountRepository.findById(userId)
            .orElseThrow { NoSuchElementException("Points account not found: $userId") }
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
