package com.lab.concurrency.scenario2

import jakarta.persistence.Column
import jakarta.persistence.Entity
import jakarta.persistence.GeneratedValue
import jakarta.persistence.GenerationType
import jakarta.persistence.Id
import jakarta.persistence.Table
import java.time.Instant

/**
 * Issued coupon row for Scenario 2.
 */
@Entity
@Table(name = "coupons")
class Coupon(
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    var id: Long? = null,

    @Column(name = "user_id", nullable = false)
    var userId: Long = 0,

    @Column(name = "coupon_code", nullable = false, length = 64)
    var couponCode: String = "",

    @Column(name = "issued_at", nullable = false)
    var issuedAt: Instant = Instant.now(),
)
