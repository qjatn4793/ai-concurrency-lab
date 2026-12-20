package com.lab.concurrency.scenario3

import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import java.util.concurrent.locks.ReentrantLock
import kotlin.concurrent.withLock

class InsufficientPointException(message: String) : RuntimeException(message)

/**
 * Scenario 3 — point deduction guarded by an in-JVM lock.
 */
@Service
class PointLockService(
    private val pointAccountRepository: PointAccountRepository,
) {

    private val lock = ReentrantLock()

    @Transactional
    fun usePoint(userId: Long, amount: Long) {
        lock.withLock {
            val account = pointAccountRepository.findByUserId(userId)
                .orElseThrow { NoSuchElementException("Point account not found for user: $userId") }

            if (account.balance < amount) {
                throw InsufficientPointException(
                    "Insufficient points for user $userId: balance=${account.balance}, requested=$amount"
                )
            }

            // Simulates the point-policy validation that runs between read and write.
            Thread.sleep(2)

            account.balance -= amount
        }
    }
}
