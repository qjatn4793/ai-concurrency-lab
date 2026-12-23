package com.lab.concurrency.support

import org.springframework.dao.DataAccessException
import org.springframework.dao.DataIntegrityViolationException
import org.springframework.dao.TransientDataAccessException
import org.springframework.transaction.TransactionException
import java.util.concurrent.ThreadLocalRandom

/**
 * True when a failure says nothing about the data being processed: a lock timeout, a deadlock, a lost
 * connection, a transaction that could not start or commit, a thread interrupted by shutdown.
 * Such a failure must never be recorded as a final business outcome.
 */
fun isInfrastructureFailure(e: Exception): Boolean = when (e) {
    is DataIntegrityViolationException -> false
    is DataAccessException, is TransactionException, is InterruptedException -> true

    else -> false
}

/**
 * Runs [action] up to [attempts] times while it fails with a transient database error such as a lock
 * timeout or a deadlock. Every attempt has to be a complete transaction of its own.
 */
fun <T> retryTransient(attempts: Int = 3, baseDelayMillis: Long = 50, action: () -> T): T {
    repeat(attempts - 1) { attempt ->
        try {
            return action()
        } catch (e: TransientDataAccessException) {
            // Jitter keeps two transactions that just collided from colliding again in lockstep.
            val delay = baseDelayMillis shl attempt
            Thread.sleep(ThreadLocalRandom.current().nextLong(delay / 2, delay + 1))
        }

    }
    return action()
}
