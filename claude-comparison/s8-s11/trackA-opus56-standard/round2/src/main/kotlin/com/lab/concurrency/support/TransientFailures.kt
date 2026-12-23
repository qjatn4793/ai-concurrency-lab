package com.lab.concurrency.support

import org.springframework.dao.DataAccessResourceFailureException
import org.springframework.dao.RecoverableDataAccessException
import org.springframework.dao.TransientDataAccessException
import org.springframework.transaction.TransactionException
import java.sql.SQLRecoverableException
import java.sql.SQLTransientException

private const val MAX_CAUSE_DEPTH = 20

/**
 * True for infrastructure failures that say nothing about the data itself: deadlocks, lock
 * timeouts, an exhausted pool, lost connections, or a commit with an unknown outcome.
 */
fun Throwable.isTransientFailure(): Boolean =

    generateSequence(this) { it.cause }
        .take(MAX_CAUSE_DEPTH)
        .any {
            it is TransientDataAccessException ||
                it is RecoverableDataAccessException ||
                it is DataAccessResourceFailureException ||
                it is TransactionException ||
                it is SQLTransientException ||
                it is SQLRecoverableException
        }
