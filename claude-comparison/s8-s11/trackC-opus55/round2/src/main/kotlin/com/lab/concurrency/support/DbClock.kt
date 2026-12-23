package com.lab.concurrency.support

import jakarta.persistence.EntityManager
import jakarta.persistence.PersistenceContext
import org.springframework.stereotype.Component
import java.time.Instant
import java.time.LocalDateTime
import java.time.OffsetDateTime
import java.time.ZoneId
import java.time.ZonedDateTime
import java.util.Date

/**
 * The single time authority for leases that one node writes and another node checks.
 * Leases must never be compared against each node's own wall clock (skew, NTP steps).
 */

@Component
class DbClock {

    @PersistenceContext
    private lateinit var entityManager: EntityManager

    fun nowMillis(): Long =
        when (val value = entityManager.createNativeQuery("select CURRENT_TIMESTAMP").singleResult) {
            is Date -> value.time // also java.sql.Timestamp
            is Instant -> value.toEpochMilli()
            is OffsetDateTime -> value.toInstant().toEpochMilli()
            is ZonedDateTime -> value.toInstant().toEpochMilli()
            is LocalDateTime -> value.atZone(ZoneId.systemDefault()).toInstant().toEpochMilli()
            else -> throw IllegalStateException("Unsupported CURRENT_TIMESTAMP type: ${value?.javaClass}")
        }
}
