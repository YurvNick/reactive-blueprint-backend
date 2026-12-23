package pers.yurvnick.reactive.blueprint.starter

import pers.yurvnick.reactive.blueprint.core.CachePort
import pers.yurvnick.reactive.blueprint.core.FlowBlock
import pers.yurvnick.reactive.blueprint.core.Outcome
import pers.yurvnick.reactive.blueprint.core.SagaRejected
import pers.yurvnick.reactive.blueprint.core.SagaStep
import pers.yurvnick.reactive.blueprint.core.StepEvent
import pers.yurvnick.reactive.blueprint.core.StepExecutor
import pers.yurvnick.reactive.blueprint.core.StepLog
import pers.yurvnick.reactive.blueprint.core.asBlock
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import reactor.core.publisher.Mono
import reactor.test.StepVerifier
import reactor.test.publisher.TestPublisher
import java.time.Duration

class ProcessPatternBlockCompositionTest {
    @Test
    fun `batch запускает сервис покупки с кэшем и сагой и сохраняет порядок строк`() {
        val recipeLogs = mutableListOf<StepLog>()
        val parentLogs = mutableListOf<StepLog>()
        val recipes = patterns(recipeLogs)
        val parent = patterns(parentLogs)
        val cacheEntries = mutableMapOf("lamp" to 600L)
        val sourceReads = mutableListOf<String>()
        val cache = recipes.cacheAside(
            object : CachePort<String, Long> {
                override fun find(key: String): Mono<Long> = Mono.justOrEmpty(cacheEntries[key])

                override fun put(key: String, value: Long): Mono<Void> =
                    Mono.fromRunnable { cacheEntries[key] = value }
            },
            source = { sku ->
                sourceReads += sku
                if (sku == "unknown") Mono.empty() else Mono.just(1200L)
            },
            recoverable = { false }
        )
        val payment = TestPublisher.create<Void>()
        val attempts = mutableListOf<String>()
        val compensation = mutableListOf<String>()
        val saga = recipes.saga(
            "checkout",
            SagaStep(
                FlowBlock.effect<Purchase>("reserve") { Mono.empty() },
                FlowBlock.effect("release") { purchase ->
                    Mono.fromRunnable { compensation += "release:${purchase.id}" }
                }
            ),
            SagaStep(
                FlowBlock.effect<Purchase>("authorize") { Mono.empty() },
                FlowBlock.effect("cancel-authorization") { purchase ->
                    Mono.fromRunnable { compensation += "cancel:${purchase.id}" }
                }
            ),
            SagaStep(FlowBlock.effect<Purchase>("capture") { purchase ->
                attempts += purchase.id
                when (purchase.id) {
                    "slow" -> payment.mono()
                    "declined" -> Mono.error(SagaRejected("PAYMENT_DECLINED"))
                    else -> Mono.empty()
                }
            })
        )
        val purchase = recipes.service(
            "purchase",
            FlowBlock.sync<Purchase, Long>("total") { checkNotNull(it.unitPrice) * it.quantity },
            cache.asBlock("catalog-cache").inState("load-price", Purchase::sku) { state, price ->
                state.copy(unitPrice = price)
            },
            saga.asBlock("pay")
        )
        val imports = parent.service(
            "import-purchases",
            FlowBlock.sync<Import, List<Outcome<Long>>>("batch-report") { it.outcomes },
            recipes.batch().asBlock(
                "batch",
                concurrency = 2,
                idFor = Purchase::id,
                operation = purchase.asBlock("process-purchase")
            ).inState("handle-rows", Import::rows) { state, outcomes -> state.copy(outcomes = outcomes) }
        )
        val input = Import(listOf(
            Purchase("slow", "lamp", 1),
            Purchase("declined", "book", 2),
            Purchase("last", "book", 1),
            Purchase("missing", "unknown", 1)
        ))
        val result = imports.execute(input, "import-42")

        assertTrue(attempts.isEmpty())
        assertTrue(sourceReads.isEmpty())
        StepVerifier.create(result)
            .then {
                assertEquals(listOf("slow", "declined"), attempts)
                assertEquals(listOf("cancel:declined", "release:declined"), compensation)
                assertEquals(1200L, cacheEntries["book"])
                assertTrue(parentLogs.none { it.step == "batch-report" })
            }
            .then { payment.complete() }
            .assertNext { report ->
                assertEquals(listOf("slow", "declined", "last", "missing"), report.map { it.operation })
                assertEquals(Outcome.Accepted("slow", 600L), report[0])
                val declined = report[1] as Outcome.Rejected
                assertTrue(declined.frames.any { it.code == "PAYMENT_DECLINED" })
                assertTrue(declined.frames.any { it.code == "COMPENSATED" })
                assertEquals(Outcome.Accepted("last", 1200L), report[2])
                val missing = report[3] as Outcome.Rejected
                assertEquals("VALUE_REQUIRED", missing.frames.single().code)
            }
            .expectComplete().verify(Duration.ofSeconds(2))

        assertEquals(listOf("book", "unknown"), sourceReads)
        assertTrue("unknown" !in cacheEntries)
        assertEquals(listOf("slow", "declined", "last"), attempts)
        assertEquals(listOf("cancel:declined", "release:declined"), compensation)
        assertTrue(recipeLogs.isEmpty())
        assertTrue(parentLogs.all { it.correlationId == "import-42" })
        val starts = parentLogs.filter { it.event == StepEvent.START }.map { it.step }
        assertEquals(4, starts.count { it == "read-cache" })
        assertEquals(2, starts.count { it == "read-source" })
        assertEquals(1, starts.count { it == "update-cache" })
        assertEquals("batch-report", starts.last())
    }

    private fun patterns(logs: MutableList<StepLog>): BlueprintPatterns = BlueprintPatterns(
        StepExecutor(observer = { logs += it }),
        BlueprintStarterProperties(),
        BlueprintRetryClassifier { false }
    )

    private data class Purchase(val id: String, val sku: String, val quantity: Int, val unitPrice: Long? = null)
    private data class Import(val rows: List<Purchase>, val outcomes: List<Outcome<Long>> = emptyList())
}
