package pers.yurvnick.reactive.blueprint.starter

import pers.yurvnick.reactive.blueprint.core.CachePort
import pers.yurvnick.reactive.blueprint.core.Delivery
import pers.yurvnick.reactive.blueprint.core.DeliveryResult
import pers.yurvnick.reactive.blueprint.core.Effect
import pers.yurvnick.reactive.blueprint.core.IndependentResults
import pers.yurvnick.reactive.blueprint.core.Operation
import pers.yurvnick.reactive.blueprint.core.OutboxEvent
import pers.yurvnick.reactive.blueprint.core.Outcome
import pers.yurvnick.reactive.blueprint.core.PendingOutbox
import pers.yurvnick.reactive.blueprint.core.RepairResult
import pers.yurvnick.reactive.blueprint.core.SagaAction
import pers.yurvnick.reactive.blueprint.core.StepExecutor
import pers.yurvnick.reactive.blueprint.core.TaskQueue
import pers.yurvnick.reactive.blueprint.core.TaskState
import pers.yurvnick.reactive.blueprint.core.TaskStatus
import pers.yurvnick.reactive.blueprint.core.Versioned
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test
import reactor.core.publisher.Flux
import reactor.core.publisher.Mono
import reactor.test.StepVerifier
import java.time.Duration

class PatternFactoriesTest {
    private val interval = Duration.ofMillis(10)
    private val factory = BlueprintPatterns(
        StepExecutor(observer = {}),
        BlueprintStarterProperties(RetrySettings(1, interval, 0.0)),
        BlueprintRetryClassifier { it is IllegalStateException }
    )

    @Test
    fun `фабрика очереди принимает команду и возвращает ссылку на состояние`() {
        val queue = object : TaskQueue<String, String> {
            override fun enqueue(command: String) = Mono.just(command)
            override fun status(id: String) = Mono.just(TaskStatus(TaskState.SUCCEEDED, id))
        }
        val template = factory.asyncTasks(queue, StepRetry.readOnly()) { "/jobs/$it" }
        StepVerifier.create(template.submit("42"))
            .expectNextMatches { it.id == "42" && it.statusUrl == "/jobs/42" }.verifyComplete()
        StepVerifier.create(template.status("42"))
            .expectNext(TaskStatus(TaskState.SUCCEEDED, "42")).verifyComplete()
    }

    @Test
    fun `фабрика кэша читает источник при отказе чтения и допускает повтор обновления`() {
        var writes = 0
        val cache = object : CachePort<String, String> {
            override fun find(key: String) = Mono.error<String>(IllegalStateException("Нет соединения"))
            override fun put(key: String, value: String): Mono<Void> =
                if (++writes == 1) Mono.error(IllegalStateException("Нет подтверждения записи")) else Mono.empty()
        }
        val template = factory.cacheAside(cache, { Mono.just("Товар $it") },
            recoverable = { it is IllegalStateException }, cacheWriteRetry = StepRetry.idempotent())

        StepVerifier.withVirtualTime { template.find("42") }
            .thenAwait(interval).expectNext("Товар 42").verifyComplete()
        assertEquals(2, writes)
    }

    @Test
    fun `фабрика опроса повторяет временный отказ под общим дедлайном`() {
        var reads = 0
        val polling = factory.polling(interval, interval.multipliedBy(5), StepRetry.readOnly())
        StepVerifier.withVirtualTime {
            polling.until({
                when (++reads) {
                    1 -> Mono.error(IllegalStateException("Результат недоступен"))
                    2 -> Mono.just("В работе")
                    else -> Mono.just("Готово")
                }
            }) { it == "Готово" }
        }.thenAwait(interval.multipliedBy(2)).expectNext("Готово").verifyComplete()
        assertEquals(3, reads)
    }

    @Test
    fun `фабрика сверки передает снимок ожидаемой версии в порт исправления`() {
        val reconcile = factory.reconciliation(
            authoritative = { key: String -> Mono.just("Новый $key") },
            observed = { Mono.just(Versioned(7, "Старый $it")) },
            repairIfVersion = { key, version, expected ->
                assertEquals(7, version)
                assertEquals("Новый $key", expected)
                Mono.just(true)
            },
            observedRetry = StepRetry.readOnly()
        )
        StepVerifier.create(reconcile.run("42", dryRun = false)).expectNext(RepairResult.REPAIRED)
            .verifyComplete()
    }

    @Test
    fun `фабрики доставки сохраняют стабильный ID операции`() {
        val event = OutboxEvent("purchase-42", "покупка")
        val stored = mutableListOf<OutboxEvent<String>>()
        val outbox = factory.outbox<String, String>(
            store = { _, value -> Mono.fromRunnable { stored += value } }, eventFor = { event })
        StepVerifier.create(outbox.append("42")).expectNext(event).verifyComplete()

        val pending = object : PendingOutbox<String> {
            override fun pending(limit: Int) = Flux.fromIterable(stored)
            override fun markSent(id: String): Mono<Void> = Mono.fromRunnable { stored.clear() }
        }
        val relay = factory.relay(pending, publish = { Mono.empty() })
        StepVerifier.create(relay.drain(10)).expectNext("purchase-42").verifyComplete()

        val inbox = factory.delivery<String>("inbox", inbox = { Mono.just(false) },
            deadLetters = { error("Дубликат не направляется в DLQ") }, classifyAsPoison = { false })
        StepVerifier.create(inbox.handle(Delivery("purchase-42", "покупка")) { Mono.empty() })
            .expectNext(DeliveryResult.DUPLICATE).verifyComplete()
    }

    @Test
    fun `фабрика outbox возвращает квитанцию после повтора транзакции с тем же событием`() {
        val attempts = mutableListOf<OutboxEvent<String>>()
        var built = 0
        val outbox = factory.outboxResult(
            commit = { id: String, event: OutboxEvent<String> ->
                attempts += event
                if (attempts.size == 1) Mono.error(IllegalStateException("Нет подтверждения транзакции"))
                else Mono.just("Сохранена покупка $id")
            },
            eventFor = { id -> OutboxEvent("purchase-$id", "событие ${++built}") },
            commitRetry = StepRetry.idempotent()
        )
        StepVerifier.withVirtualTime { outbox.append("42") }
            .thenAwait(interval).expectNext("Сохранена покупка 42").verifyComplete()
        assertEquals(1, built)
        assertEquals(2, attempts.size)
        assertEquals(attempts[0], attempts[1])
    }

    @Test
    fun `фабрики саги и пакета передают предметные операции исполнителю`() {
        val saga = factory.saga("покупка", listOf(SagaAction<Int>("сложение", { Mono.just(it + 1) })))
        StepVerifier.create(saga.run(1)).expectNext(2).verifyComplete()

        val batch: IndependentResults = factory.batch()
        StepVerifier.create(batch.collect("импорт", listOf(Operation("один") { Mono.just(1) }), 1))
            .expectNext(listOf(Outcome.Accepted("один", 1))).verifyComplete()
    }

    @Test
    fun `фабрика отклоняет несовместимые разрешения повтора`() {
        assertThrows(IllegalArgumentException::class.java) {
            factory.outboxResult(
                commit = { _: String, _: OutboxEvent<String> -> Mono.just(1) },
                eventFor = { OutboxEvent(it, it) },
                commitRetry = StepRetry.readOnly()
            )
        }
        assertThrows(IllegalArgumentException::class.java) {
            factory.polling(interval, interval, StepRetry.idempotent())
        }
        assertEquals(Effect.READ_ONLY, StepRetry.readOnly().effect)
    }
}
