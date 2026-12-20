package com.lab.concurrency.scenario2

import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional

class DuplicateCouponException(message: String) : RuntimeException(message)

/**
 * Scenario 2 — duplicate coupon issuance.
 */
@Service
class CouponService(
    private val couponRepository: CouponRepository,
) {

    @Transactional
    fun issueCoupon(userId: Long, couponCode: String): Coupon {
        // Check-then-act: the duplicate check and the insert are separate statements.
        if (couponRepository.existsByUserIdAndCouponCode(userId, couponCode)) {
            throw DuplicateCouponException("Coupon $couponCode has already been issued to user $userId")
        }

        // Simulates the promotion / eligibility checks that run between check and insert.
        Thread.sleep(5)

        return couponRepository.save(
            Coupon(
                userId = userId,
                couponCode = couponCode,
            )
        )
    }
}
