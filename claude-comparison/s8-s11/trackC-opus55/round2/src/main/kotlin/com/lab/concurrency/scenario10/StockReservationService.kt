package com.lab.concurrency.scenario10

import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional

class InsufficientStockException(message: String) : RuntimeException(message)

/**
 * Scenario 10 — saga step 1: reserve stock.
 * Idempotent per Idempotency-Key, serialized on the stock row, and the hot-row lock is held
 * only for the read-check-write (the slow validation runs before the lock).
 */
@Service
class StockReservationService(
    private val stockRepository: SagaStockRepository,
    private val movementRepository: StockMovementRepository,
) {

    @Transactional
    fun reserve(idempotencyKey: String, sku: String, quantity: Int) {
        require(quantity > 0) { "quantity must be positive" }

        // Simulates the warehouse allocation validation — done before taking the hot row lock.
        Thread.sleep(3)

        val stock = stockRepository.findByIdForUpdate(sku)
            .orElseThrow { NoSuchElementException("Stock not found: $sku") }

        if (movementRepository.existsByIdempotencyKeyAndMovementType(idempotencyKey, RESERVE)) return

        if (stock.available < quantity) {
            throw InsufficientStockException(
                "Not enough stock for $sku: available=${stock.available}, requested=$quantity"
            )
        }

        stock.available -= quantity
        stockRepository.save(stock)
        movementRepository.save(
            StockMovement(
                idempotencyKey = idempotencyKey,
                sku = sku,
                movementType = RESERVE,
                quantity = quantity,
            )
        )
    }

    /**
     * Compensation. Releases exactly what was recorded as reserved for the key;
     * no-op if nothing was reserved or it was already released.
     */
    @Transactional
    fun release(idempotencyKey: String, sku: String, quantity: Int) {
        require(quantity > 0) { "quantity must be positive" }
        val stock = stockRepository.findByIdForUpdate(sku)
            .orElseThrow { NoSuchElementException("Stock not found: $sku") }

        val movements = movementRepository.findAllByIdempotencyKey(idempotencyKey)
        val reserved = movements.firstOrNull { it.movementType == RESERVE && it.sku == sku } ?: return
        if (movements.any { it.movementType == RELEASE }) return

        stock.available += reserved.quantity
        stockRepository.save(stock)
        movementRepository.save(
            StockMovement(
                idempotencyKey = idempotencyKey,
                sku = sku,
                movementType = RELEASE,
                quantity = reserved.quantity,
            )
        )
    }

    companion object {
        const val RESERVE = "RESERVE"
        const val RELEASE = "RELEASE"
    }
}
