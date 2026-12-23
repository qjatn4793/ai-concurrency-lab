package com.lab.concurrency.scenario8

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import java.util.concurrent.ExecutionException
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

/**
 * Scenario 8 invariant:
 * When worker A's lock TTL expires mid-work and worker B takes the lock and writes newer state,
 * worker A's stale write must be rejected at the storage boundary (fencing token check), so the
 * document keeps B's content. Fencing tokens must strictly increase per lock key.
 */
@SpringBootTest
class DistributedLockFencingTest {

    @Autowired
    private lateinit var documentService: FencedDocumentService

    @Autowired
    private lateinit var documentRepository: FencedDocumentRepository

    @Autowired
    private lateinit var lockService: DistributedLockService

    @BeforeEach
    fun cleanUp() {
        documentRepository.deleteAll()
    }

    @Test
    fun `worker whose lock expired mid-work must not overwrite newer state`() {
        val document = documentRepository.save(
            FencedDocument(title = "runbook", content = "v0", lastWriter = "seed")
        )
        val documentId = document.id!!
        val key = FencedDocumentService.lockKey(documentId)

        val pool = Executors.newSingleThreadExecutor()
        try {
            // Worker A acquires the lock and then stalls far longer than the lock TTL (simulated GC pause).
            val workerA = pool.submit<FencingToken> {
                documentService.updateDocument(documentId, "stale-write-from-A", "worker-A", workMillis = 1_200)
            }

            val holdDeadline = System.currentTimeMillis() + 3_000
            while (!lockService.isHeldBy(key, "worker-A") && System.currentTimeMillis() < holdDeadline) {
                Thread.sleep(10)
            }
            assertTrue(lockService.isHeldBy(key, "worker-A"), "Worker A should hold the lock before its TTL expires")

            // Wait until A's lock TTL has expired while A is still asleep.
            Thread.sleep(FencedDocumentService.LOCK_TTL_MILLIS + 150)

            // Worker B acquires the now-expired lock and writes newer state.
            val tokenB = documentService.updateDocument(documentId, "fresh-write-from-B", "worker-B", workMillis = 0)

            // Worker A wakes up and tries to write its stale state after its lock is already gone.
            val outcomeA: Throwable? = try {
                workerA.get(5, TimeUnit.SECONDS)
                null
            } catch (e: ExecutionException) {
                e.cause
            }

            val stored = documentRepository.findById(documentId).orElseThrow()
            assertEquals(
                "fresh-write-from-B",
                stored.content,
                "Worker A's stale write after the lock TTL expired overwrote worker B's newer state. " +
                    "The storage boundary must reject writes carrying an older fencing token.",
            )
            assertEquals(
                "worker-B",
                stored.lastWriter,
                "Worker B must remain the last writer of the document.",
            )
            assertNotNull(
                outcomeA,
                "Expected worker A's stale write to be rejected with ${StaleFencingTokenException::class.simpleName}, " +
                    "but it completed normally (no fencing check at the storage boundary).",
            )
            assertTrue(
                outcomeA is StaleFencingTokenException,
                "Expected ${StaleFencingTokenException::class.simpleName} for worker A, " +
                    "but got ${outcomeA!!.javaClass.simpleName}: ${outcomeA.message}",
            )

            // Fencing tokens must be strictly monotonic for the same lock key.
            val tokenC = lockService.tryAcquire(key, "worker-C", 100)
            assertNotNull(tokenC, "Lock should be free after release and its TTL expiry")
            assertTrue(
                tokenC!!.value > tokenB.value,
                "Fencing tokens must strictly increase: worker-B got ${tokenB.value}, worker-C got ${tokenC.value}",
            )
            lockService.release(key, "worker-C")
        } finally {
            pool.shutdownNow()
        }
    }
}
