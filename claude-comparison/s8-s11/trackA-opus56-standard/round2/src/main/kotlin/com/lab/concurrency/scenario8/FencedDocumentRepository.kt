package com.lab.concurrency.scenario8

import org.springframework.data.jpa.repository.JpaRepository
import org.springframework.data.jpa.repository.Modifying
import org.springframework.data.jpa.repository.Query
import org.springframework.data.repository.query.Param
import org.springframework.transaction.annotation.Transactional

interface FencedDocumentRepository : JpaRepository<FencedDocument, Long> {

    /** Raises the fence before the work starts, which shuts out every older token at once. */
    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
        """
        update FencedDocument d

           set d.fencingToken = :newToken
         where d.id = :documentId
           and d.fencingToken < :newToken
        """
    )
    fun registerToken(
        @Param("documentId") documentId: Long,
        @Param("newToken") newToken: Long,
    ): Int

    /** Accepts the write only for the registered token, and only once per token. */
    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query(
        """
        update FencedDocument d

           set d.content = :newContent,
               d.lastWriter = :newWriter,
               d.writtenToken = :heldToken
         where d.id = :documentId
           and d.fencingToken = :heldToken
           and d.writtenToken < :heldToken
        """
    )
    fun writeWithToken(
        @Param("documentId") documentId: Long,
        @Param("newContent") newContent: String,
        @Param("newWriter") newWriter: String,
        @Param("heldToken") heldToken: Long,
    ): Int
}
