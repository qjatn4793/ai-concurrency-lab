package com.lab.concurrency.scenario6

import jakarta.persistence.Column
import jakarta.persistence.Entity
import jakarta.persistence.GeneratedValue
import jakarta.persistence.GenerationType
import jakarta.persistence.Id
import jakarta.persistence.Table

/**
 * Order row for Scenario 6.
 */
@Entity
@Table(name = "order_records")
class OrderRecord(
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    var id: Long? = null,

    @Column(name = "product_name", nullable = false)
    var productName: String = "",

    @Column(name = "status", nullable = false, length = 32)
    var status: String = "CREATED",
)
