package com.lab.concurrency.scenario1

import jakarta.persistence.Column
import jakarta.persistence.Entity
import jakarta.persistence.GeneratedValue
import jakarta.persistence.GenerationType
import jakarta.persistence.Id
import jakarta.persistence.Table

/**
 * Product stock row for Scenario 1.
 */
@Entity
@Table(name = "stocks")
class Stock(
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    var id: Long? = null,

    @Column(name = "product_name", nullable = false)
    var productName: String = "",

    @Column(name = "quantity", nullable = false)
    var quantity: Int = 0,
)
