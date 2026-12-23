package com.lab.concurrency.scenario10

import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional

class InsufficientStockException(message: String) : RuntimeException(message)

/**
 * Scenario 10 — saga step 1: reserve stock (and its compensation, release).
 * Both directions are idempotent per Idempotency-Key, so a resumed saga can call them again.
 */
@Service
class StockReservationService(
    private val stockRepository: SagaStockRepository,
    private val movementRepository: StockMovementRepository,
) {

    /** No-op when [idempotencyKey] already holds a reservation. */
    @Transactional
    fun reserve(idempotencyKey: String, sku: String, quantity: Int) {
        val alreadyReserved = movementRepository.findAllByIdempotencyKey(idempotencyKey)
            .any { it.movementType == RESERVE }
        if (alreadyReserved) return

        // Fast pre-check only; the conditional update below is what actually decides.
        val stock = stockRepository.findById(sku)
            .orElseThrow { NoSuchElementException("Stock not found: $sku") }
        if (stock.available < quantity) {
            throw InsufficientStockException(
                "Not enough stock for $sku: available=${stock.available}, requested=$quantity"
            )
        }

        // Simulates the warehouse allocation validation between read and write.
        Thread.sleep(3)

        if (stockRepository.decreaseIfAvailable(sku, quantity) == 0) {
            throw InsufficientStockException(
                "Not enough stock for $sku: taken by a concurrent reservation, requested=$quantity"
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

    /** No-op when nothing was reserved for [idempotencyKey] or it was already released. */
    @Transactional
    fun release(idempotencyKey: String, sku: String, quantity: Int) {
        val movements = movementRepository.findAllByIdempotencyKey(idempotencyKey)
        if (movements.none { it.movementType == RESERVE } || movements.any { it.movementType == RELEASE }) return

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

    companion object {
        const val RESERVE = "RESERVE"
        const val RELEASE = "RELEASE"
    }
}
