package com.lab.concurrency.scenario8

import org.springframework.data.jpa.repository.JpaRepository
import org.springframework.data.jpa.repository.Modifying
import org.springframework.data.jpa.repository.Query
import org.springframework.transaction.annotation.Transactional

interface FencedDocumentRepository : JpaRepository<FencedDocument, Long> {

    /**
     * Storage-boundary fencing check: the row is updated only when the stored token is older
     * than the writer's token. Returns 0 when a newer token already wrote this row.
     */
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Transactional
    @Query(
        "update FencedDocument d set d.content = :content, d.lastWriter = :writer, d.fencingToken = :token " +
            "where d.id = :id and d.fencingToken < :token"
    )
    fun updateIfNewerToken(id: Long, content: String, writer: String, token: Long): Int
}
