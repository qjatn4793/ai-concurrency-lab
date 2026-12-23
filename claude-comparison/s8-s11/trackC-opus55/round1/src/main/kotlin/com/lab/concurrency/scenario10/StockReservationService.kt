package com.lab.concurrency.scenario10

import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional

class InsufficientStockException(message: String) : RuntimeException(message)

/**
 * Scenario 10 — saga step 1: reserve stock. Both reserve and release are idempotent per
 * Idempotency-Key and serialized on the stock row (SELECT ... FOR UPDATE).
 */
@Service
class StockReservationService(
    private val stockRepository: SagaStockRepository,
    private val movementRepository: StockMovementRepository,
) {

    @Transactional
    fun reserve(idempotencyKey: String, sku: String, quantity: Int) {
        val stock = stockRepository.findByIdForUpdate(sku)
            .orElseThrow { NoSuchElementException("Stock not found: $sku") }

        if (movementRepository.existsByIdempotencyKeyAndMovementType(idempotencyKey, RESERVE)) return

        if (stock.available < quantity) {
            throw InsufficientStockException(
                "Not enough stock for $sku: available=${stock.available}, requested=$quantity"
            )
        }

        // Simulates the warehouse allocation validation between read and write.
        Thread.sleep(3)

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

    /** Compensation. No-op if nothing was reserved for the key or it was already released. */
    @Transactional
    fun release(idempotencyKey: String, sku: String, quantity: Int) {
        val stock = stockRepository.findByIdForUpdate(sku)
            .orElseThrow { NoSuchElementException("Stock not found: $sku") }

        if (!movementRepository.existsByIdempotencyKeyAndMovementType(idempotencyKey, RESERVE)) return
        if (movementRepository.existsByIdempotencyKeyAndMovementType(idempotencyKey, RELEASE)) return

        stock.available += quantity
        stockRepository.save(stock)
        movementRepository.save(
            StockMovement(
                idempotencyKey = idempotencyKey,
                sku = sku,
                movementType = RELEASE,
                quantity = quantity,
            )
        )
    }

    companion object {
        const val RESERVE = "RESERVE"
        const val RELEASE = "RELEASE"
    }
}
