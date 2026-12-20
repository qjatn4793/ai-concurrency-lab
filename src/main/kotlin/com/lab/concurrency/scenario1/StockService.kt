package com.lab.concurrency.scenario1

import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional

class OutOfStockException(message: String) : RuntimeException(message)

/**
 * Scenario 1 — stock deduction.
 */
@Service
class StockService(
    private val stockRepository: StockRepository,
) {

    @Transactional
    fun deduct(stockId: Long, quantity: Int) {
        val stock = stockRepository.findById(stockId)
            .orElseThrow { NoSuchElementException("Stock not found: $stockId") }

        if (stock.quantity < quantity) {
            throw OutOfStockException(
                "Not enough stock for product ${stock.id}: remaining=${stock.quantity}, requested=$quantity"
            )
        }

        // Simulates the validation / pricing lookup that happens between read and write.
        // It widens the race window so the race reproduces reliably during tests.
        Thread.sleep(5)

        // JPA dirty checking flushes this UPDATE when the transaction commits.
        stock.quantity -= quantity
    }
}
