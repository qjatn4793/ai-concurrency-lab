package com.lab.concurrency.scenario11

import jakarta.persistence.Column
import jakarta.persistence.Entity
import jakarta.persistence.GeneratedValue
import jakarta.persistence.GenerationType
import jakarta.persistence.Id
import jakarta.persistence.Table

/**
 * One settlement row: move [amount] from [debitAccountId] to [creditAccountId].
 */
@Entity
@Table(name = "settlement_entries")
class SettlementEntry(
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    var id: Long? = null,

    @Column(name = "debit_account_id", nullable = false)
    var debitAccountId: Long = 0,

    @Column(name = "credit_account_id", nullable = false)
    var creditAccountId: Long = 0,

    @Column(name = "amount", nullable = false)
    var amount: Long = 0,

    @Column(name = "status", nullable = false, length = 16)
    var status: String = PENDING,

    @Column(name = "failure_reason", length = 255)
    var failureReason: String? = null,
) {
    companion object {
        const val PENDING = "PENDING"
        const val SETTLED = "SETTLED"
        const val FAILED = "FAILED"
    }
}
