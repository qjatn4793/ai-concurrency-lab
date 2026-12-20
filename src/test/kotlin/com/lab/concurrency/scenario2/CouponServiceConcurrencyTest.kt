package com.lab.concurrency.scenario2

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.dao.DataIntegrityViolationException
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

/**
 * Scenario 2 invariant:
 * 50 concurrent issuance requests for the same (userId, couponCode) must persist
 * exactly one coupon and reject the other 49.
 */
@SpringBootTest
class CouponServiceConcurrencyTest {

    @Autowired
    private lateinit var couponService: CouponService

    @Autowired
    private lateinit var couponRepository: CouponRepository

    @BeforeEach
    fun cleanUp() {
        couponRepository.deleteAll()
    }

    @Test
    fun `50 concurrent requests for the same coupon must issue exactly one coupon`() {
        val threadCount = 50
        val userId = 42L
        val couponCode = "WELCOME-2026"

        val pool = Executors.newFixedThreadPool(threadCount)
        val ready = CountDownLatch(threadCount)
        val start = CountDownLatch(1)
        val done = CountDownLatch(threadCount)
        val successCount = AtomicInteger()
        val rejections = ConcurrentLinkedQueue<Throwable>()
        val unexpectedFailures = ConcurrentLinkedQueue<Throwable>()

        try {
            repeat(threadCount) {
                pool.submit {
                    ready.countDown()
                    try {
                        start.await()
                        couponService.issueCoupon(userId, couponCode)
                        successCount.incrementAndGet()
                    } catch (e: DuplicateCouponException) {
                        // Expected: the service detected the duplicate.
                        rejections.add(e)
                    } catch (e: DataIntegrityViolationException) {
                        // Expected: the database rejected the duplicate (e.g. a unique constraint).
                        rejections.add(e)
                    } catch (t: Throwable) {
                        unexpectedFailures.add(t)
                    } finally {
                        done.countDown()
                    }
                }
            }

            assertTrue(ready.await(10, TimeUnit.SECONDS), "Worker threads did not become ready in time")
            start.countDown()
            assertTrue(done.await(60, TimeUnit.SECONDS), "Concurrent coupon requests did not finish in time")
        } finally {
            pool.shutdownNow()
        }

        val issuedCount = couponRepository.countByUserIdAndCouponCode(userId, couponCode)

        assertTrue(
            unexpectedFailures.isEmpty(),
            "Unexpected failures: ${summarize(unexpectedFailures)}",
        )
        assertEquals(
            1,
            issuedCount,
            "Expected exactly 1 coupon ($couponCode) for user $userId, " +
                "but $issuedCount coupons were persisted (duplicate issuance).",
        )
        assertEquals(
            1,
            successCount.get(),
            "Expected exactly 1 issuance request to succeed, but ${successCount.get()} succeeded " +
                "(${rejections.size} were rejected).",
        )
    }

    private fun summarize(failures: Collection<Throwable>): String =
        failures.take(3).joinToString("; ") { "${it.javaClass.simpleName}: ${it.message}" }
}
