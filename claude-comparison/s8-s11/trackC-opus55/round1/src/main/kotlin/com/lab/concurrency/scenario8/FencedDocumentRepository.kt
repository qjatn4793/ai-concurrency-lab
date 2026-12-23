package com.lab.concurrency.scenario8

import org.springframework.data.jpa.repository.JpaRepository
import org.springframework.data.jpa.repository.Modifying
import org.springframework.data.jpa.repository.Query
import org.springframework.data.repository.query.Param
import org.springframework.transaction.annotation.Transactional

interface FencedDocumentRepository : JpaRepository<FencedDocument, Long> {

    /**
     * Compare-and-set write at the storage boundary: only applies when [token] is strictly newer
     * than the token of the last successful write. Returns the number of updated rows (0 = stale).
     */
    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)

    @Query(
        "update FencedDocument d " +
            "set d.content = :content, d.lastWriter = :writer, d.fencingToken = :token " +
            "where d.id = :id and d.fencingToken < :token"
    )
    fun updateIfNewerFencingToken(
        @Param("id") id: Long,
        @Param("content") content: String,
        @Param("writer") writer: String,
        @Param("token") token: Long,
    ): Int
}
