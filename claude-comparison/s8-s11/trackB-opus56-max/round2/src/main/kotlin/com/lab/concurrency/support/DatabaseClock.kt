package com.lab.concurrency.support

import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.stereotype.Component

/**
 * The one clock all nodes share: the database's.
 *
 * A lease written by one node is judged by another, so it must not depend on either node's own clock.
 * Time only decides when somebody may try. Whether a write is valid is always decided by a token, a
 * sequence or a status in the row itself.
 *
 * H2 and PostgreSQL keep current_timestamp fixed for a whole transaction, so read it once per transaction.
 */
@Component
class DatabaseClock(private val jdbcTemplate: JdbcTemplate) {


    fun nowMillis(): Long =
        checkNotNull(jdbcTemplate.queryForObject(NOW_MILLIS_SQL, Long::class.java))

    companion object {
        private const val NOW_MILLIS_SQL =
            "select cast(extract(epoch from current_timestamp) * 1000 as bigint)"
    }
}
