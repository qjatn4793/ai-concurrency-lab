package com.lab.concurrency.scenario10

import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional

class InsufficientStockException(message: String) : RuntimeException(message)

/**
 * Scenario 10 — saga step 1: reserve stock. Reserve and release are both idempotent per
 * Idempotency-Key, and the stock decrement itself is an atomic conditional UPDATE.
 */
@Service
class StockReservationService(
    private val stockRepository: SagaStockRepository,
    private val movementRepository: StockMovementRepository,
) {

    @Transactional
    fun reserve(idempotencyKey: String, sku: String, quantity: Int) {
        val existing = movementRepository.findAllByIdempotencyKey(idempotencyKey)
        if (existing.any { it.movementType == RESERVE }) return

        val decremented = stockRepository.decrementIfEnough(sku, quantity)
        if (decremented == 0) {
            if (!stockRepository.existsById(sku)) throw NoSuchElementException("Stock not found: $sku")
            throw InsufficientStockException("Not enough stock for $sku: requested=$quantity")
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
        val existing = movementRepository.findAllByIdempotencyKey(idempotencyKey)
        if (existing.any { it.movementType == RELEASE }) return
        if (existing.none { it.movementType == RESERVE }) return // nothing was reserved

        stockRepository.increment(sku, quantity)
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
