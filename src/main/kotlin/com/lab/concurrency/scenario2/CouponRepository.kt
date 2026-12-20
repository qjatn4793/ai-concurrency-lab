package com.lab.concurrency.scenario2

import org.springframework.data.jpa.repository.JpaRepository

interface CouponRepository : JpaRepository<Coupon, Long> {

    fun existsByUserIdAndCouponCode(userId: Long, couponCode: String): Boolean

    fun countByUserIdAndCouponCode(userId: Long, couponCode: String): Long
}
