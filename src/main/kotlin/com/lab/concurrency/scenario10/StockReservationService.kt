package com.lab.concurrency.scenario10

import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional

class InsufficientStockException(message: String) : RuntimeException(message)

/**
 * Scenario 10 — saga step 1: reserve stock.
 */
@Service
class StockReservationService(
    private val stockRepository: SagaStockRepository,
    private val movementRepository: StockMovementRepository,
) {

    @Transactional
    fun reserve(idempotencyKey: String, sku: String, quantity: Int) {
        val stock = stockRepository.findById(sku)
            .orElseThrow { NoSuchElementException("Stock not found: $sku") }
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

    @Transactional
    fun release(idempotencyKey: String, sku: String, quantity: Int) {
        val stock = stockRepository.findById(sku)
            .orElseThrow { NoSuchElementException("Stock not found: $sku") }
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
