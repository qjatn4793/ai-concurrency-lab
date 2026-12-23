package com.lab.concurrency.scenario8

import jakarta.persistence.Column
import jakarta.persistence.Entity
import jakarta.persistence.Id
import jakarta.persistence.Table

/**
 * One row per lock key. The row is never deleted, because [fencingToken] must survive releases,
 * expiries and restarts.
 */
@Entity
@Table(name = "distributed_locks")
class DistributedLock(
    @Id
    @Column(name = "lock_key", length = 128)

    var lockKey: String = "",

    @Column(name = "lease_owner", length = 128)
    var leaseOwner: String? = null,

    @Column(name = "lease_until", nullable = false)
    var leaseUntil: Long = 0,

    @Column(name = "fencing_token", nullable = false)
    var fencingToken: Long = 0,
)
