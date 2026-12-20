package com.lab.concurrency.scenario5

import org.springframework.orm.ObjectOptimisticLockingFailureException
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Propagation
import org.springframework.transaction.annotation.Transactional

class InsufficientInventoryException(message: String) : RuntimeException(message)

/**
 * Scenario 5 — inventory deduction with optimistic locking and retries.
 */
@Service
class InventoryRetryService(
    private val inventoryItemRepository: InventoryItemRepository,
) {

    private val maxAttempts = 100

    @Transactional
    fun deduct(itemId: Long, quantity: Int) {
        for (attempt in 1..maxAttempts) {
            try {
                tryDeductOnce(itemId, quantity)
                return
            } catch (e: ObjectOptimisticLockingFailureException) {
                // Version conflict: retry the deduction.
            }
        }
        throw IllegalStateException(
            "Inventory deduction did not complete for item $itemId after $maxAttempts attempts"
        )
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    fun tryDeductOnce(itemId: Long, quantity: Int) {
        val item = inventoryItemRepository.findById(itemId)
            .orElseThrow { NoSuchElementException("Inventory item not found: $itemId") }

        if (item.quantity < quantity) {
            throw InsufficientInventoryException(
                "Not enough inventory for item ${item.id}: remaining=${item.quantity}, requested=$quantity"
            )
        }

        // Simulates the warehouse allocation lookup that runs between read and write.
        Thread.sleep(5)

        item.quantity -= quantity
    }
}
