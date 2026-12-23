package com.lab.concurrency.scenario8

import org.springframework.data.jpa.repository.JpaRepository
import org.springframework.data.jpa.repository.Modifying
import org.springframework.data.jpa.repository.Query
import org.springframework.data.repository.query.Param
import org.springframework.transaction.annotation.Transactional

interface FencedDocumentRepository : JpaRepository<FencedDocument, Long> {

    /**
     * Fencing check and write in one statement, so nothing can happen between the two.
     * Returns 0 when a write with the same or a newer token was already accepted.
     * The write is committed when this method returns.
     */
    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
        """
        update FencedDocument d
           set d.content = :newContent,
               d.lastWriter = :writer,
               d.fencingToken = :token
         where d.id = :documentId
           and d.fencingToken < :token
        """
    )
    fun writeIfTokenIsNewer(
        @Param("documentId") documentId: Long,
        @Param("newContent") newContent: String,
        @Param("writer") writer: String,
        @Param("token") token: Long,

    ): Int
}
