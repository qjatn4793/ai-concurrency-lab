package com.lab.concurrency.support

import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.stereotype.Component
import java.sql.Timestamp

/**
 * Single time source for leases shared by several nodes.
 *
 * It only decides when a lease may be taken over (liveness). Safety never depends on it: that is
 * the job of fencing tokens, epochs and conditional updates.
 */
@Component
class DatabaseClock(private val jdbcTemplate: JdbcTemplate) {

    fun nowMillis(): Long =

        jdbcTemplate.queryForObject("select current_timestamp", Timestamp::class.java)!!.time
}
