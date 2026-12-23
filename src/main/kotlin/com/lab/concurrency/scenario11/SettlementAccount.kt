package com.lab.concurrency.scenario11

import jakarta.persistence.Column
import jakarta.persistence.Entity
import jakarta.persistence.GeneratedValue
import jakarta.persistence.GenerationType
import jakarta.persistence.Id
import jakarta.persistence.Table

/**
 * Ledger account used by the settlement batch in Scenario 11.
 */
@Entity
@Table(name = "settlement_accounts")
class SettlementAccount(
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    var id: Long? = null,

    @Column(name = "owner_name", nullable = false)
    var ownerName: String = "",

    @Column(name = "balance", nullable = false)
    var balance: Long = 0,
)
