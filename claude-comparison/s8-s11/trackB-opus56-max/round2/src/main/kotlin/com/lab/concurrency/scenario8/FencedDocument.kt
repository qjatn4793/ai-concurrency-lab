package com.lab.concurrency.scenario8

import jakarta.persistence.Column
import jakarta.persistence.Entity
import jakarta.persistence.GeneratedValue
import jakarta.persistence.GenerationType
import jakarta.persistence.Id
import jakarta.persistence.Table

/**
 * Document row for Scenario 8.
 */
@Entity
@Table(name = "fenced_documents")
class FencedDocument(
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    var id: Long? = null,

    @Column(name = "title", nullable = false)
    var title: String = "",

    @Column(name = "content", nullable = false)
    var content: String = "",

    @Column(name = "last_writer", nullable = false)
    var lastWriter: String = "",

    /**
     * Highest fencing token accepted so far.
     * Only [FencedDocumentRepository.writeIfTokenIsNewer] advances it.
     */

    @Column(name = "fencing_token", nullable = false)
    var fencingToken: Long = 0,
)
