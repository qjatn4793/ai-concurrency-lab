package com.lab.concurrency.scenario4

import jakarta.persistence.Column
import jakarta.persistence.Entity
import jakarta.persistence.GeneratedValue
import jakarta.persistence.GenerationType
import jakarta.persistence.Id
import jakarta.persistence.Table

/**
 * Bank account row for Scenario 4.
 */
@Entity
@Table(name = "accounts")
class Account(
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    var id: Long? = null,

    @Column(name = "owner_name", nullable = false)
    var ownerName: String = "",

    @Column(name = "balance", nullable = false)
    var balance: Long = 0,
)
