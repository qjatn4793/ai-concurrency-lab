package com.lab.concurrency.scenario8

import org.springframework.data.jpa.repository.JpaRepository

interface FencedDocumentRepository : JpaRepository<FencedDocument, Long>
