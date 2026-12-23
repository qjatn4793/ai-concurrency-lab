package com.lab.concurrency.scenario10

import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional

class InsufficientStockException(message: String) : RuntimeException(message)

/**
 * Scenario 10 — saga step 1: reserve stock (and its compensation, release).
 *
 * Both operations are idempotent per Idempotency-Key. The movement row and the stock change commit
 * together, and the unique constraint on the movement rejects a concurrent duplicate as a whole.
 */
@Service
class StockReservationService(
    private val stockRepository: SagaStockRepository,
    private val movementRepository: StockMovementRepository,
    private val sagaStepGuard: SagaStepGuard,
) {

    @Transactional
    fun reserve(idempotencyKey: String, sku: String, quantity: Int) {
        sagaStepGuard.enter(idempotencyKey, SAGA_IN_PROGRESS)
        if (findMovement(idempotencyKey, sku, RESERVE) != null) return

        // Simulates the warehouse allocation validation. No stock row is locked while it runs.
        Thread.sleep(3)

        // Check and decrement in one statement, so two checkouts can never act on the same read.
        if (stockRepository.decreaseIfAvailable(sku, quantity) == 0) {
            val stock = stockRepository.findById(sku)
                .orElseThrow { NoSuchElementException("Stock not found: $sku") }
            throw InsufficientStockException(
                "Not enough stock for $sku: available=${stock.available}, requested=$quantity"
            )
        }
        saveMovement(idempotencyKey, sku, RESERVE, quantity)
    }

    /** Returns the quantity recorded by [reserve]; [quantity] itself is not trusted for the undo. */
    @Transactional
    fun release(idempotencyKey: String, sku: String, quantity: Int) {
        sagaStepGuard.enter(idempotencyKey, SAGA_COMPENSATING)

        // Nothing to undo when the reservation never committed or was already released.
        val reserved = findMovement(idempotencyKey, sku, RESERVE) ?: return
        if (findMovement(idempotencyKey, sku, RELEASE) != null) return

        if (stockRepository.increase(sku, reserved.quantity) == 0) {
            throw NoSuchElementException("Stock not found: $sku")
        }
        saveMovement(idempotencyKey, sku, RELEASE, reserved.quantity)
    }

    private fun findMovement(idempotencyKey: String, sku: String, movementType: String): StockMovement? =
        movementRepository.findByIdempotencyKeyAndSkuAndMovementType(idempotencyKey, sku, movementType)

    private fun saveMovement(idempotencyKey: String, sku: String, movementType: String, quantity: Int) {
        movementRepository.save(
            StockMovement(
                idempotencyKey = idempotencyKey,
                sku = sku,
                movementType = movementType,
                quantity = quantity,
            )
        )
    }

    companion object {
        const val RESERVE = "RESERVE"
        const val RELEASE = "RELEASE"
    }
}
