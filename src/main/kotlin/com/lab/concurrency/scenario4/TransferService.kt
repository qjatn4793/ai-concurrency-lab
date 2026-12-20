package com.lab.concurrency.scenario4

import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional

class InsufficientBalanceException(message: String) : RuntimeException(message)

/**
 * Scenario 4 — account-to-account transfer.
 */
@Service
class TransferService(
    private val accountRepository: AccountRepository,
) {

    @Transactional
    fun transfer(fromId: Long, toId: Long, amount: Long) {
        require(fromId != toId) { "Self transfer is not allowed" }
        require(amount > 0) { "Transfer amount must be positive" }

        val from = accountRepository.findByIdForUpdate(fromId)
            .orElseThrow { NoSuchElementException("Account not found: $fromId") }

        // Simulates the transfer-limit / fraud check that runs between the two row locks.
        Thread.sleep(5)

        val to = accountRepository.findByIdForUpdate(toId)
            .orElseThrow { NoSuchElementException("Account not found: $toId") }

        if (from.balance < amount) {
            throw InsufficientBalanceException(
                "Insufficient balance for account ${from.id}: balance=${from.balance}, requested=$amount"
            )
        }

        from.balance -= amount
        to.balance += amount
    }
}
