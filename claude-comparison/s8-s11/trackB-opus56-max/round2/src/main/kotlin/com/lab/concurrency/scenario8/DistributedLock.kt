package com.lab.concurrency.scenario8

import jakarta.persistence.Column
import jakarta.persistence.Entity
import jakarta.persistence.Id
import jakarta.persistence.Table

/**
 * One row per lock key. Never deleted: [fencingToken] has to keep counting across leases and restarts.
 */
@Entity
@Table(name = "distributed_locks")
class DistributedLock(
    @Id
    @Column(name = "lock_key", length = 128)
    var lockKey: String = "",


    @Column(name = "lock_owner", nullable = false, length = 64)
    var owner: String = "",

    @Column(name = "expires_at", nullable = false)
    var expiresAt: Long = 0,

    /** Last fencing token issued for this key. */
    @Column(name = "fencing_token", nullable = false)
    var fencingToken: Long = 0,
)
