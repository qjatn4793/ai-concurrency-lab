package com.lab.concurrency.scenario11

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest

/**
 * Scenario 11 invariants:
 * 1. Keyset-cursor progress: every seeded PENDING entry must end SETTLED (or FAILED) — no row may be
 *    skipped because pages shifted while other rows were settled or inserted.
 * 2. Reverse lock-order pairs (A->B and B->A) must not deadlock.
 * 3. One poison-pill entry must be isolated as FAILED without rolling back the rest of its chunk.
 * 4. Each SETTLED entry is applied exactly once; the total balance is conserved.
 */
@SpringBootTest
class SettlementBatchConcurrencyTest {

    @Autowired
    private lateinit var settlementBatchService: SettlementBatchService

    @Autowired
    private lateinit var entryRepository: SettlementEntryRepository

    @Autowired
    private lateinit var accountRepository: SettlementAccountRepository

    @BeforeEach
    fun cleanUp() {
        entryRepository.deleteAll()
        accountRepository.deleteAll()
    }

    @Test
    fun `batch must settle every entry despite concurrent inserts, reverse lock order and a poison pill`() {
        val a1 = accountRepository.save(SettlementAccount(ownerName = "merchant-A", balance = 1_000_000)).id!!
        val a2 = accountRepository.save(SettlementAccount(ownerName = "merchant-B", balance = 1_000_000)).id!!
        val a3 = accountRepository.save(SettlementAccount(ownerName = "merchant-C", balance = 1_000_000)).id!!
        val a4 = accountRepository.save(SettlementAccount(ownerName = "merchant-D", balance = 1_000_000)).id!!
        val initialBalances = accountRepository.findAll().associate { it.id!! to it.balance }
        val initialTotal = initialBalances.values.sum()

        val entryCount = 80
        val seeds = (0 until entryCount).map { i ->
            when {
                // First entry of each page / chunk: one direction for the first sub-batch ...
                i % 10 == 0 -> SettlementEntry(debitAccountId = a1, creditAccountId = a2, amount = 10)
                // ... and the reverse direction for the second sub-batch (reverse lock order).
                i % 10 == 5 -> SettlementEntry(debitAccountId = a2, creditAccountId = a1, amount = 10)
                i % 2 == 0 -> SettlementEntry(debitAccountId = a3, creditAccountId = a4, amount = 10)
                else -> SettlementEntry(debitAccountId = a4, creditAccountId = a3, amount = 10)
            }
        }.toMutableList()

        // Poison pill in the middle of a chunk: its debit account does not exist.
        seeds[12] = SettlementEntry(debitAccountId = 9_999_999L, creditAccountId = a3, amount = 10)

        val saved = entryRepository.saveAll(seeds)
        val poisonEntryId = saved[12].id!!
        val seededIds = saved.map { it.id!! }.toSet()

        // Rows are inserted concurrently while the batch is paging through the table.
        val inserter = Thread {
            repeat(10) {
                Thread.sleep(15)
                entryRepository.save(SettlementEntry(debitAccountId = a3, creditAccountId = a4, amount = 1))
            }
        }
        inserter.start()
        val report = try {
            settlementBatchService.runBatch(chunkSize = 10, parallelism = 2)
        } finally {
            inserter.join(10_000)
        }

        val all = entryRepository.findAll()
        val seeded = all.filter { it.id in seededIds }

        val failed = seeded.filter { it.status == SettlementEntry.FAILED }
        assertEquals(
            listOf(poisonEntryId),
            failed.map { it.id },
            "Only the poison-pill entry may end up FAILED, but got ${failed.map { it.id to it.failureReason }}.",
        )
        assertEquals(
            0,
            seeded.count { it.status == SettlementEntry.PENDING },
            "Every seeded entry must reach a terminal state; " +
                "${seeded.count { it.status == SettlementEntry.PENDING }} were left PENDING (rows skipped).",
        )
        assertEquals(
            entryCount - 1,
            seeded.count { it.status == SettlementEntry.SETTLED },
            "Every non-poison seeded entry must be SETTLED, but only ${seeded.count { it.status == SettlementEntry.SETTLED }} were.",
        )
        assertEquals(
            setOf(poisonEntryId),
            report.failedEntryIds,
            "Report must report exactly the poison-pill entry as failed, but got ${report.failedEntryIds}.",
        )
        assertEquals(1, report.failedCount, "Report failedCount must be 1 (the poison pill).")
        assertTrue(
            report.settledCount >= entryCount - 1,
            "Report settledCount=${report.settledCount} should account for at least ${entryCount - 1} entries.",
        )

        // Balances must equal applying exactly the SETTLED entries once, and the total must be conserved.
        val expected = initialBalances.toMutableMap()
        for (entry in all.filter { it.status == SettlementEntry.SETTLED }) {
            expected.merge(entry.debitAccountId, -entry.amount) { a, b -> a + b }
            expected.merge(entry.creditAccountId, entry.amount) { a, b -> a + b }
        }
        val actual = accountRepository.findAll().associate { it.id!! to it.balance }
        assertEquals(
            expected,
            actual,
            "Account balances must equal applying each SETTLED entry exactly once.",
        )
        assertEquals(
            initialTotal,
            actual.values.sum(),
            "Settlement transfers must conserve the total balance.",
        )
    }
}
