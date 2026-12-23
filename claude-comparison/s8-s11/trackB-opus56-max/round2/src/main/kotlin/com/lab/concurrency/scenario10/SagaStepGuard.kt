package com.lab.concurrency.scenario10

import com.lab.concurrency.support.DatabaseClock
import org.springframework.stereotype.Component

/** The saga has left the phase this step belongs to, because another request moved it on. */
class SagaPhaseChangedException(message: String) : RuntimeException(message)

/**
 * Ties every saga step to the phase the saga is in.
 *
 * [enter] updates the saga row inside the step's own transaction, and the row lock it takes lasts until
 * that transaction ends. The saga therefore cannot change phase between this check and the step's
 * commit. A request that was paused and wakes up after somebody else started the compensation is
 * stopped here, no matter what its clock or its lease says.
 */
@Component
class SagaStepGuard(
    private val sagaTransactionRepository: SagaTransactionRepository,
    private val clock: DatabaseClock,
) {

    /** Has to be called first in the step's transaction. */
    fun enter(idempotencyKey: String, phase: String) {
        if (sagaTransactionRepository.heartbeat(idempotencyKey, phase, clock.nowMillis()) == 1) return

        // A step called on its own, without a saga row, has no phase to respect.
        if (sagaTransactionRepository.existsById(idempotencyKey)) {
            throw SagaPhaseChangedException("Saga $idempotencyKey is no longer $phase")
        }
    }
}
