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
) {

    @Transactional
    fun reserve(idempotencyKey: String, sku: String, quantity: Int) {
        if (hasMovement(idempotencyKey, sku, RESERVE)) return

        // Simulates the warehouse allocation validation. No row lock is held while it runs.
        Thread.sleep(3)

        // Check and decrement in one statement, so two checkouts can never act on the same read.
        if (stockRepository.decreaseIfAvailable(sku, quantity) == 0) {
            val stock = stockRepository.findById(sku)
                .orElseThrow { NoSuchElementException("Stock not found: $sku") }
            throw InsufficientStockException(
                "Not enough stock for $sku: available=${stock.available}, requested=$quantity"

            )
        }
        movementRepository.save(
            StockMovement(
                idempotencyKey = idempotencyKey,
                sku = sku,
                movementType = RESERVE,
                quantity = quantity,
            )
        )
    }

    @Transactional
    fun release(idempotencyKey: String, sku: String, quantity: Int) {
        // Nothing to undo when the reservation never committed or was already released.
        if (!hasMovement(idempotencyKey, sku, RESERVE)) return

        if (hasMovement(idempotencyKey, sku, RELEASE)) return

        if (stockRepository.increase(sku, quantity) == 0) {
            throw NoSuchElementException("Stock not found: $sku")
        }
        movementRepository.save(
            StockMovement(
                idempotencyKey = idempotencyKey,
                sku = sku,
                movementType = RELEASE,
                quantity = quantity,
            )
        )
    }

    private fun hasMovement(idempotencyKey: String, sku: String, movementType: String): Boolean =

        movementRepository.existsByIdempotencyKeyAndSkuAndMovementType(idempotencyKey, sku, movementType)

    companion object {
        const val RESERVE = "RESERVE"
        const val RELEASE = "RELEASE"
    }
}
