package com.lab.concurrency.scenario10

import jakarta.persistence.Column
import jakarta.persistence.Entity
import jakarta.persistence.GeneratedValue
import jakarta.persistence.GenerationType
import jakarta.persistence.Id
import jakarta.persistence.Table
import jakarta.persistence.UniqueConstraint

@Entity
@Table(name = "saga_stocks")
class SagaStock(
    @Id
    @Column(name = "sku", length = 64)
    var sku: String = "",


    @Column(name = "available", nullable = false)
    var available: Int = 0,
)

/** At most one RESERVE and one RELEASE per Idempotency-Key and SKU. */
@Entity
@Table(
    name = "saga_stock_movements",
    uniqueConstraints = [
        UniqueConstraint(
            name = "uk_saga_stock_movements_key_sku_type",
            columnNames = ["idempotency_key", "sku", "movement_type"],
        ),
    ],
)

class StockMovement(
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    var id: Long? = null,

    @Column(name = "idempotency_key", nullable = false, length = 64)
    var idempotencyKey: String = "",

    @Column(name = "sku", nullable = false, length = 64)
    var sku: String = "",

    @Column(name = "movement_type", nullable = false, length = 16)
    var movementType: String = "",

    @Column(name = "quantity", nullable = false)
    var quantity: Int = 0,

)

/** At most one payment per Idempotency-Key. */
@Entity
@Table(
    name = "saga_payments",
    uniqueConstraints = [
        UniqueConstraint(
            name = "uk_saga_payments_key",
            columnNames = ["idempotency_key"],
        ),
    ],
)
class SagaPayment(
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)

    var id: Long? = null,

    @Column(name = "idempotency_key", nullable = false, length = 64)
    var idempotencyKey: String = "",

    @Column(name = "order_id", nullable = false, length = 64)
    var orderId: String = "",

    @Column(name = "amount", nullable = false)
    var amount: Long = 0,

    @Column(name = "status", nullable = false, length = 16)
    var status: String = "CHARGED",
)

/** At most one CHARGE and one REFUND per Idempotency-Key. */

@Entity
@Table(
    name = "saga_payment_ledger",
    uniqueConstraints = [
        UniqueConstraint(
            name = "uk_saga_payment_ledger_key_type",
            columnNames = ["idempotency_key", "entry_type"],
        ),
    ],
)
class PaymentLedger(
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    var id: Long? = null,

    @Column(name = "idempotency_key", nullable = false, length = 64)

    var idempotencyKey: String = "",

    @Column(name = "entry_type", nullable = false, length = 16)
    var entryType: String = "",

    @Column(name = "amount", nullable = false)
    var amount: Long = 0,
)

@Entity
@Table(name = "saga_points_accounts")
class PointsAccount(
    @Id
    @Column(name = "user_id")
    var userId: Long = 0,


    @Column(name = "balance", nullable = false)
    var balance: Long = 0,
)

/** At most one GRANT and one REVOKE per Idempotency-Key. */
@Entity
@Table(
    name = "saga_points_ledger",
    uniqueConstraints = [
        UniqueConstraint(
            name = "uk_saga_points_ledger_key_type",
            columnNames = ["idempotency_key", "entry_type"],
        ),
    ],
)
class PointsLedger(

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    var id: Long? = null,

    @Column(name = "idempotency_key", nullable = false, length = 64)
    var idempotencyKey: String = "",

    @Column(name = "user_id", nullable = false)
    var userId: Long = 0,

    @Column(name = "entry_type", nullable = false, length = 16)
    var entryType: String = "",

    @Column(name = "amount", nullable = false)
    var amount: Long = 0,
)


@Entity
@Table(name = "saga_transactions")
class SagaTransaction(
    @Id
    @Column(name = "idempotency_key", length = 64)
    var idempotencyKey: String = "",

    @Column(name = "order_id", nullable = false, length = 64)
    var orderId: String = "",

    @Column(name = "amount", nullable = false)
    var amount: Long = 0,

    @Column(name = "status", nullable = false, length = 32)
    var status: String = "IN_PROGRESS",


    @Column(name = "updated_at", nullable = false)
    var updatedAt: Long = 0,
)
