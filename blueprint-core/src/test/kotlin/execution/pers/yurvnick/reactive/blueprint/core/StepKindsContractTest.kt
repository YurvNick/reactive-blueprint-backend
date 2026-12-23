package pers.yurvnick.reactive.blueprint.core

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import reactor.core.publisher.Flux
import reactor.core.publisher.Mono
import reactor.core.scheduler.Schedulers
import reactor.test.StepVerifier
import java.time.Duration

class StepKindsContractTest {
    @Test
    @DisplayName("Синхронный шаг ленив и выполняется в потоке подписчика")
    fun `sync step is lazy and executes on the subscribing thread`() {
        val records = mutableListOf<StepLog>()
        var executed = false
        val subscriber = Thread.currentThread()
        val step = StepExecutor(observer = records::add).sync("dispatch", "choose-plan") {
            executed = true
            Thread.currentThread()
        }

        assertTrue(records.isEmpty())
        assertEquals(false, executed)
        StepVerifier.create(step).assertNext { assertSame(subscriber, it) }.verifyComplete()
        assertTrue(executed)
        assertEquals(listOf(StepEvent.START, StepEvent.SUCCESS), records.map(StepLog::event))
    }

    @Test
    @DisplayName("Обычное вычисление возвращает значение и журналируется без publisher")
    fun `plain computation returns a value and logs without creating a source`() {
        val records = mutableListOf<StepLog>()
        val steps = StepExecutor(observer = records::add)

        val value = steps.compute("dispatch", "choose-plan", ExecutionContext("trace-rules")) { "LOCAL" }

        assertEquals("LOCAL", value)
        assertEquals(listOf(StepEvent.START, StepEvent.SUCCESS), records.map(StepLog::event))
        assertEquals(listOf("trace-rules", "trace-rules"), records.map(StepLog::correlationId))
    }

    @Test
    @DisplayName("Вычисление в map сохраняет корреляцию и кадры шага при смене планировщика")
    fun `computation in map preserves trace and step frames after a scheduler hop`() {
        val records = mutableListOf<StepLog>()
        val root = InvalidCommand("QUOTE_INVALID")
        val steps = StepExecutor(observer = records::add)
        val mapped = steps.flowWithContext("dispatch") { context ->
            Mono.delay(Duration.ofMillis(1)).map {
                steps.compute<String>("dispatch", "validate-quote", context) { throw root }
            }
        }

        StepVerifier.create(ExecutionContext("trace-map").propagate(mapped))
            .expectErrorSatisfies {
                val failure = it as FlowFailure
                assertSame(root, failure.cause)
                assertEquals(listOf("operation", "step", "flow"), failure.frames.map(ErrorFrame::component))
                assertEquals("validate-quote", failure.frames[1].operation)
            }.verify(Duration.ofSeconds(2))
        assertEquals(listOf(StepEvent.START, StepEvent.ERROR), records.map(StepLog::event))
        assertEquals(listOf("trace-map", "trace-map"), records.map(StepLog::correlationId))
    }

    @Test
    @DisplayName("Успешный побочный эффект журналируется без значения-заглушки")
    fun `successful effect needs no placeholder value to be logged as success`() {
        val records = mutableListOf<StepLog>()
        val steps = StepExecutor(observer = records::add)

        StepVerifier.create(steps.effect("outbox", "publish") { Mono.empty() }).verifyComplete()
        StepVerifier.create(steps.run<String>("outbox", "lookup") { Mono.empty() }).verifyComplete()

        assertEquals(listOf(StepEvent.START, StepEvent.SUCCESS, StepEvent.START, StepEvent.EMPTY),
            records.map(StepLog::event))
    }

    @Test
    @DisplayName("Блокирующий порт выполняется на переданном планировщике")
    fun `blocking bridge uses the explicitly provided I O scheduler`() {
        val scheduler = Schedulers.newBoundedElastic(1, 4, "legacy-io")
        try {
            val step = StepExecutor(observer = {}).blocking("legacy", "lookup", scheduler) {
                Thread.currentThread().name
            }
            StepVerifier.create(step).assertNext { assertTrue(it.startsWith("legacy-io")) }
                .expectComplete().verify(Duration.ofSeconds(2))
        } finally {
            scheduler.dispose()
        }
    }

    @Test
    @DisplayName("Поток сохраняет спрос на элементы и журналирует отмену подписчиком")
    fun `stream step preserves demand and records downstream cancellation`() {
        val records = mutableListOf<StepLog>()
        val demand = mutableListOf<Long>()
        val updates = StepExecutor(observer = records::add).stream("dispatch", "updates") {
            Flux.range(1, 3).doOnRequest(demand::add)
        }

        StepVerifier.create(ExecutionContext("trace-sse").propagate(updates), 0)
            .then { assertTrue(demand.isEmpty()) }
            .thenRequest(1)
            .expectNext(1)
            .thenCancel().verify(Duration.ofSeconds(2))

        assertEquals(listOf(1L), demand)
        assertEquals(listOf(StepEvent.START, StepEvent.CANCEL), records.map(StepLog::event))
        assertEquals(listOf("trace-sse", "trace-sse"), records.map(StepLog::correlationId))
    }

    @Test
    @DisplayName("Ошибка добавляет кадры шага и цепочки, подписчик сохраняет полученные элементы")
    fun `stream failure keeps prior elements and appends step and flow frames`() {
        val records = mutableListOf<StepLog>()
        val steps = StepExecutor(observer = records::add)
        val root = IllegalStateException("remote stream closed")

        StepVerifier.create(steps.flowStream("dispatch") {
            steps.stream("dispatch", "updates") { Flux.just("pending").concatWith(Flux.error(root)) }
        })
            .expectNext("pending")
            .expectErrorSatisfies {
                val failure = it as FlowFailure
                assertSame(root, failure.cause)
                assertEquals(listOf("operation", "step", "flow"), failure.frames.map(ErrorFrame::component))
            }.verify(Duration.ofSeconds(2))
        assertEquals(listOf(StepEvent.START, StepEvent.ERROR), records.map(StepLog::event))
    }
}
