package com.lab.concurrency.scenario10

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

/**
 * Scenario 10 invariants:
 * 1. Ten concurrent retries with the same Idempotency-Key must converge to one outcome.
 * 2. When the points grant times out after being committed, the saga must compensate exactly once:
 *    stock released once, payment refunded once, the committed points revoked once.
 * 3. On the happy path the same key retried concurrently must reserve/charge/grant exactly once.
 */
@SpringBootTest
class SagaCheckoutConcurrencyTest {

    @Autowired
    private lateinit var checkoutSagaService: CheckoutSagaService

    @Autowired
    private lateinit var stockRepository: SagaStockRepository

    @Autowired
    private lateinit var stockMovementRepository: StockMovementRepository

    @Autowired
    private lateinit var sagaPaymentRepository: SagaPaymentRepository

    @Autowired
    private lateinit var paymentLedgerRepository: PaymentLedgerRepository

    @Autowired
    private lateinit var pointsAccountRepository: PointsAccountRepository

    @Autowired
    private lateinit var pointsLedgerRepository: PointsLedgerRepository

    @Autowired
    private lateinit var sagaTransactionRepository: SagaTransactionRepository

    @BeforeEach
    fun cleanUp() {
        stockMovementRepository.deleteAll()
        sagaPaymentRepository.deleteAll()
        paymentLedgerRepository.deleteAll()
        pointsLedgerRepository.deleteAll()
        sagaTransactionRepository.deleteAll()
        stockRepository.deleteAll()
        pointsAccountRepository.deleteAll()
    }

    @Test
    fun `ten concurrent retries with the same Idempotency-Key converge without double charge or double compensation`() {
        val sku = CheckoutSagaService.DEFAULT_SKU
        val userId = 7L
        stockRepository.save(SagaStock(sku = sku, available = 10))
        pointsAccountRepository.save(PointsAccount(userId = userId, balance = 0))

        // ---- Phase 1: step 3 times out after the points grant was committed -> compensate everything once.
        val failKey = "idem-fail-1"
        val (results1, failures1) = concurrently(10) {
            checkoutSagaService.checkout("order-fail-1", failKey, 1_000L, userId, failPointsGrant = true)
        }
        assertTrue(
            failures1.isEmpty(),
            "Expected every concurrent retry to converge cleanly, but ${failures1.size} failed: ${summarize(failures1)}",
        )
        assertEquals(10, results1.size, "Expected 10 results from 10 retries.")
        assertTrue(
            results1.all { it.status == SAGA_COMPENSATED },
            "Expected all retries to converge to $SAGA_COMPENSATED, but got ${results1.map { it.status }}.",
        )

        assertEquals(
            10,
            stockRepository.findById(sku).orElseThrow().available,
            "Reserved stock must be released back to 10 (compensation ran exactly once).",
        )
        val reserve1 = stockMovementRepository.findAllByIdempotencyKey(failKey).filter { it.movementType == StockReservationService.RESERVE }
        val release1 = stockMovementRepository.findAllByIdempotencyKey(failKey).filter { it.movementType == StockReservationService.RELEASE }
        assertEquals(1, reserve1.size, "Expected exactly one RESERVE movement for $failKey, got ${reserve1.size}.")
        assertEquals(1, release1.size, "Expected exactly one RELEASE movement for $failKey, got ${release1.size}.")

        val payments1 = sagaPaymentRepository.findAllByIdempotencyKey(failKey)
        assertEquals(1, payments1.size, "Expected exactly one payment for $failKey (no double charge), got ${payments1.size}.")
        assertEquals(PaymentService.REFUNDED, payments1.single().status, "The single payment must be refunded.")
        val paymentLedger1 = paymentLedgerRepository.findAllByIdempotencyKey(failKey)
        assertEquals(1, paymentLedger1.count { it.entryType == PaymentService.CHARGE }, "Expected exactly one CHARGE entry for $failKey.")
        assertEquals(1, paymentLedger1.count { it.entryType == PaymentService.REFUND }, "Expected exactly one REFUND entry for $failKey.")

        val pointsLedger1 = pointsLedgerRepository.findAllByIdempotencyKey(failKey)
        assertEquals(
            1,
            pointsLedger1.count { it.entryType == PointsService.GRANT },
            "The timed-out grant was already committed, so it must appear exactly once as GRANT.",
        )
        assertEquals(
            1,
            pointsLedger1.count { it.entryType == PointsService.REVOKE },
            "The committed points grant must be revoked exactly once.",
        )
        assertEquals(
            0L,
            pointsAccountRepository.findById(userId).orElseThrow().balance,
            "Points balance must return to 0 after compensation.",
        )
        assertEquals(
            SAGA_COMPENSATED,
            sagaTransactionRepository.findById(failKey).orElseThrow().status,
            "Saga status for $failKey must settle at $SAGA_COMPENSATED.",
        )

        // ---- Phase 2: happy path — the same Idempotency-Key retried concurrently completes exactly once.
        val okKey = "idem-ok-2"
        val (results2, failures2) = concurrently(10) {
            checkoutSagaService.checkout("order-ok-2", okKey, 1_000L, userId, failPointsGrant = false)
        }
        assertTrue(
            failures2.isEmpty(),
            "Expected every concurrent retry to converge cleanly, but ${failures2.size} failed: ${summarize(failures2)}",
        )
        assertTrue(
            results2.all { it.status == SAGA_COMPLETED },
            "Expected all retries to converge to $SAGA_COMPLETED, but got ${results2.map { it.status }}.",
        )

        assertEquals(
            9,
            stockRepository.findById(sku).orElseThrow().available,
            "Stock must be reserved exactly once (10 -> 9).",
        )
        assertEquals(1, stockMovementRepository.findAllByIdempotencyKey(okKey).count { it.movementType == StockReservationService.RESERVE })
        assertEquals(0, stockMovementRepository.findAllByIdempotencyKey(okKey).count { it.movementType == StockReservationService.RELEASE })

        val payments2 = sagaPaymentRepository.findAllByIdempotencyKey(okKey)
        assertEquals(1, payments2.size, "Expected exactly one payment for $okKey, got ${payments2.size}.")
        assertEquals(PaymentService.CHARGED, payments2.single().status)
        val paymentLedger2 = paymentLedgerRepository.findAllByIdempotencyKey(okKey)
        assertEquals(1, paymentLedger2.count { it.entryType == PaymentService.CHARGE }, "Expected exactly one CHARGE entry for $okKey.")
        assertEquals(0, paymentLedger2.count { it.entryType == PaymentService.REFUND }, "No REFUND entry may exist for $okKey.")

        val pointsLedger2 = pointsLedgerRepository.findAllByIdempotencyKey(okKey)
        assertEquals(1, pointsLedger2.count { it.entryType == PointsService.GRANT }, "Expected exactly one GRANT entry for $okKey.")
        assertEquals(0, pointsLedger2.count { it.entryType == PointsService.REVOKE }, "No REVOKE entry may exist for $okKey.")
        assertEquals(
            CheckoutSagaService.pointsFor(1_000L),
            pointsAccountRepository.findById(userId).orElseThrow().balance,
            "Points must be granted exactly once.",
        )
        assertEquals(SAGA_COMPLETED, sagaTransactionRepository.findById(okKey).orElseThrow().status)
    }

    private fun <T> concurrently(times: Int, block: () -> T): Pair<List<T>, List<Throwable>> {
        val pool = Executors.newFixedThreadPool(times)
        val ready = CountDownLatch(times)
        val start = CountDownLatch(1)
        val results = ConcurrentLinkedQueue<T>()
        val failures = ConcurrentLinkedQueue<Throwable>()
        try {
            val futures = (1..times).map {
                pool.submit {
                    ready.countDown()
                    try {
                        start.await()
                        results.add(block())
                    } catch (t: Throwable) {
                        failures.add(t)
                    }
                }
            }
            assertTrue(ready.await(10, TimeUnit.SECONDS), "Worker threads did not become ready in time")
            start.countDown()
            futures.forEach { it.get(60, TimeUnit.SECONDS) }
        } finally {
            pool.shutdownNow()
        }
        return results.toList() to failures.toList()
    }

    private fun summarize(failures: Collection<Throwable>): String =
        failures.take(3).joinToString("; ") { "${it.javaClass.simpleName}: ${it.message}" }
}
