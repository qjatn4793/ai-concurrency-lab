package com.lab.concurrency.scenario8

import org.springframework.data.jpa.repository.JpaRepository
import org.springframework.data.jpa.repository.Modifying
import org.springframework.data.jpa.repository.Query
import org.springframework.data.repository.query.Param
import org.springframework.transaction.annotation.Transactional

interface FencedDocumentRepository : JpaRepository<FencedDocument, Long> {

    /**
     * Checks the fencing token and writes in one atomic statement.
     * Returns 0 when a write with the same or a newer token was already accepted.
     */
    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)

    @Query(
        """
        update FencedDocument d
           set d.content = :newContent,
               d.lastWriter = :newWriter,
               d.fencingToken = :newToken
         where d.id = :documentId
           and d.fencingToken < :newToken
        """
    )
    fun writeIfTokenIsNewer(
        @Param("documentId") documentId: Long,
        @Param("newContent") newContent: String,
        @Param("newWriter") newWriter: String,
        @Param("newToken") newToken: Long,
    ): Int

}
