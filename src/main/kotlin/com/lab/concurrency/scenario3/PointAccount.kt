package com.lab.concurrency.scenario3

import jakarta.persistence.Column
import jakarta.persistence.Entity
import jakarta.persistence.GeneratedValue
import jakarta.persistence.GenerationType
import jakarta.persistence.Id
import jakarta.persistence.Table

/**
 * Point balance row for Scenario 3.
 */
@Entity
@Table(name = "point_accounts")
class PointAccount(
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    var id: Long? = null,

    @Column(name = "user_id", nullable = false, unique = true)
    var userId: Long = 0,

    @Column(name = "balance", nullable = false)
    var balance: Long = 0,
)
