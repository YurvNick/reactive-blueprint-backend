package pers.yurvnick.reactive.blueprint.core

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import reactor.core.publisher.Mono
import reactor.test.StepVerifier
import reactor.test.publisher.TestPublisher
import java.time.Duration
import java.util.concurrent.TimeoutException

class ProcessContractsTest {
    private val steps = StepExecutor(observer = {})

    @Test
    @DisplayName("Сага отменяет выполненные блоки в обратном порядке и пропускает невыполненные")
    fun `confirmed rejection compensates in reverse order even when one undo fails`() {
        val calls = mutableListOf<String>()
        val saga = Saga.fromBlocks(
            "checkout", listOf(
                SagaStep(
                    FlowBlock.effect<String>("create") { Mono.empty() },
                    FlowBlock.effect<String>("undo-create") { Mono.fromRunnable { calls += "cancel" } }
                ),
                SagaStep(
                    FlowBlock.effect<String>("reserve") { Mono.empty() },
                    FlowBlock.effect<String>("undo-reserve") {
                        Mono.fromRunnable {
                            calls += "release"
                            error("warehousing failure")
                        }
                    }
                ),
                SagaStep(
                    FlowBlock.effect<String>("optional") { error("skip expected") }.onlyWhen { false },
                    FlowBlock.effect<String>("undo-optional") { Mono.fromRunnable { calls += "undo skipped" } }
                ),
                SagaStep(FlowBlock.effect<String>("pay") { Mono.error(SagaRejected("DECLINED")) })
            ), steps
        )

        StepVerifier.create(saga.run("42")).expectErrorSatisfies {
            val failure = it as FlowFailure
            assertEquals("COMPENSATION_INCOMPLETE", failure.frames.first { f -> f.component == "saga" }.code)
            assertEquals("DECLINED", (failure.cause as SagaRejected).code)
        }.verify()
        assertEquals(listOf("release", "cancel"), calls)
    }

    @Test
    @DisplayName("Неизвестный результат требует сверки, автоматический откат не запускается")
    fun `unknown remote outcome requires reconciliation instead of silent undo`() {
        var undoCalled = false
        val saga = Saga(
            "checkout", listOf(
                SagaAction<String>("reserve", { Mono.just(it) }, { Mono.fromRunnable { undoCalled = true } }),
                SagaAction("pay", { Mono.error(TimeoutException()) })
            ), steps
        )

        StepVerifier.create(saga.run("42")).expectErrorSatisfies {
            assertEquals(
                "RECONCILIATION_REQUIRED",
                (it as FlowFailure).frames.first { f -> f.component == "saga" }.code
            )
        }.verify()
        assertFalse(undoCalled)
    }

    @Test
    fun `пустой результат блока саги требует сверки без автоматической компенсации`() {
        var undoCalled = false
        val saga = Saga.fromBlocks(
            "checkout", listOf(
                SagaStep(
                    FlowBlock.effect<String>("reserve") { Mono.empty() },
                    FlowBlock.effect<String>("undo-reserve") { Mono.fromRunnable { undoCalled = true } }
                ),
                SagaStep(FlowBlock.write<String, String>("pay") { Mono.empty() })
            ), steps
        )

        StepVerifier.create(saga.run("42")).expectErrorSatisfies {
            val failure = it as FlowFailure
            assertEquals("pay", failure.frames.first { frame -> frame.component == "step" }.operation)
            assertEquals("RECONCILIATION_REQUIRED", failure.frames.first { frame -> frame.component == "saga" }.code)
        }.verify()
        assertFalse(undoCalled)
    }

    @Test
    @DisplayName("Опрос ждёт между чтениями и останавливается на терминальном результате")
    fun `polling spaces reads and stops as soon as the terminal result arrives`() {
        var reads = 0
        StepVerifier.withVirtualTime {
            Polling(Duration.ofSeconds(2), Duration.ofSeconds(8))
                .until({ Mono.fromSupplier { ++reads } }, { it == 3 })
        }.expectSubscription().expectNoEvent(Duration.ofMillis(3_999))
            .thenAwait(Duration.ofMillis(1)).expectNext(3).verifyComplete()
        assertEquals(3, reads)
    }

    @Test
    @DisplayName("У чтений незавершённого результата общий лимит времени")
    fun `polling has a single time budget for pending results`() {
        StepVerifier.withVirtualTime {
            Polling(Duration.ofSeconds(1), Duration.ofSeconds(3)).until({ Mono.just(false) }, { it })
        }.expectSubscription().thenAwait(Duration.ofSeconds(3)).verifyError(TimeoutException::class.java)
    }

    @Test
    @DisplayName("При прямом вызове опроса сохраняется ошибка с уже собранными кадрами")
    fun `standalone polling preserves the original adapter failure and frames`() {
        val failure = FlowFailure(
            listOf(ErrorFrame("partner", "get-status", "UNAVAILABLE")),
            IllegalStateException("partner unavailable")
        )
        val polling = Polling(Duration.ofSeconds(1), Duration.ofSeconds(3))

        StepVerifier.create(polling.until({ Mono.error<Boolean>(failure) }, { it }))
            .expectErrorSatisfies { assertSame(failure, it) }.verify()
    }

    @Test
    @DisplayName("При сбое кэша источник читается один раз, ошибка записи в кэш подавляется")
    fun `cache outage reads the canonical value once and ignores cache put outage`() {
        val outage = IllegalStateException("cache unavailable")
        var reads = 0
        val journal = mutableListOf<StepLog>()
        val cache = object : CachePort<String, String> {
            override fun find(key: String): Mono<String> = Mono.error(outage)
            override fun put(key: String, value: String): Mono<Void> = Mono.error(outage)
        }
        val lookup = CacheAside(
            cache, { Mono.fromSupplier { reads++; "canonical" } },
            { it === outage }, StepExecutor(observer = journal::add)
        )

        StepVerifier.create(ExecutionContext("trace-cache").propagate(lookup.find("key")))
            .expectNext("canonical").verifyComplete()
        assertEquals(1, reads)
        assertEquals(
            listOf("read-cache", "read-source", "update-cache"),
            journal.filter { it.event == StepEvent.START }.map { it.step })
        assertEquals(setOf("trace-cache"), journal.map { it.correlationId }.toSet())
    }

    @Test
    @DisplayName("Пробная сверка не пишет, исправление использует прочитанную версию")
    fun `dry run skips writes and live repair uses the observed revision`() {
        val attempted = mutableListOf<Long>()
        val reconciliation = Reconciliation(
            authoritative = { _: String -> Mono.just(10) },
            observed = { Mono.just(Versioned(12, 8)) },
            repairIfVersion = { _, version, _ -> attempted += version; Mono.just(false) }
        )
        StepVerifier.create(reconciliation.run("key", dryRun = true)).expectNext(RepairResult.DIFF_FOUND)
            .verifyComplete()
        assertEquals(emptyList<Long>(), attempted)
        StepVerifier.create(reconciliation.run("key", dryRun = false)).expectNext(RepairResult.VERSION_CHANGED)
            .verifyComplete()
        assertEquals(listOf(12L), attempted)
    }

    @Test
    @DisplayName("Ссылка на статус появляется после подтверждения очереди")
    fun `acceptance waits for the queue receipt before returning status URL`() {
        val receipt = TestPublisher.create<String>()
        val queue = object : TaskQueue<String, String> {
            override fun enqueue(command: String) = receipt.mono()
            override fun status(id: String): Mono<TaskStatus<String>> = Mono.empty()
        }
        StepVerifier.create(AsyncTasks(queue) { "/jobs/$it" }.submit("report"))
            .then { receipt.emit("42") }
            .expectNext(TaskAccepted("42", "/jobs/42")).verifyComplete()
    }
}
