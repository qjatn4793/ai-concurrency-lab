package com.lab.concurrency.scenario10

import org.springframework.data.jpa.repository.JpaRepository

interface SagaStockRepository : JpaRepository<SagaStock, String>

interface StockMovementRepository : JpaRepository<StockMovement, Long> {

    fun findAllByIdempotencyKey(idempotencyKey: String): List<StockMovement>
}

interface SagaPaymentRepository : JpaRepository<SagaPayment, Long> {

    fun findAllByIdempotencyKey(idempotencyKey: String): List<SagaPayment>
}

interface PaymentLedgerRepository : JpaRepository<PaymentLedger, Long> {

    fun findAllByIdempotencyKey(idempotencyKey: String): List<PaymentLedger>
}

interface PointsAccountRepository : JpaRepository<PointsAccount, Long>

interface PointsLedgerRepository : JpaRepository<PointsLedger, Long> {

    fun findAllByIdempotencyKey(idempotencyKey: String): List<PointsLedger>
}

interface SagaTransactionRepository : JpaRepository<SagaTransaction, String>
