package com.lab.concurrency.scenario5

import jakarta.persistence.Column
import jakarta.persistence.Entity
import jakarta.persistence.GeneratedValue
import jakarta.persistence.GenerationType
import jakarta.persistence.Id
import jakarta.persistence.Table
import jakarta.persistence.Version

/**
 * Inventory row for Scenario 5.
 */
@Entity
@Table(name = "inventory_items")
class InventoryItem(
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    var id: Long? = null,

    @Column(name = "sku", nullable = false, length = 64)
    var sku: String = "",

    @Column(name = "quantity", nullable = false)
    var quantity: Int = 0,

    @Version
    @Column(name = "version", nullable = false)
    var version: Long = 0,
)
