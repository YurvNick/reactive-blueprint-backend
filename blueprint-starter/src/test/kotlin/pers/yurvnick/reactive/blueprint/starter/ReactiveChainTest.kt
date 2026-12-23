package pers.yurvnick.reactive.blueprint.starter

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import pers.yurvnick.reactive.blueprint.core.*
import reactor.core.publisher.Flux
import reactor.core.publisher.Mono
import reactor.test.StepVerifier
import reactor.test.publisher.TestPublisher
import java.time.Duration
import java.util.concurrent.atomic.AtomicLong

class ReactiveChainTest {
    private val timeout = Duration.ofSeconds(2)

    @Test
    fun `сервис передаёт состояние финальному блоку после записи и ждёт его реактивный ответ`() {
        val saved = TestPublisher.create<Void>()
        val receipt = TestPublisher.create<String>()
        val calls = mutableListOf<String>()
        val logs = mutableListOf<StepLog>()
        val service = patterns(logs).service(
            name = "checkout",
            blocks = listOf(
                Step.calculate("total", calculate = { quantity: Int -> quantity * 120 }) { _, total -> total },
                Step.writeEffect("commit") { total ->
                    calls += "commit:$total"
                    saved.mono()
                }
            ),
            result = FlowBlock.read<Int, String>("receipt") { total ->
                calls += "receipt:$total"
                receipt.mono()
            }
        )
        val response = service.execute(3, "checkout-1")
        assertEquals(emptyList<String>(), calls)

        StepVerifier.create(response)
            .then { assertEquals(listOf("commit:360"), calls) }
            .then { saved.complete() }
            .then { assertEquals(listOf("commit:360", "receipt:360"), calls) }
            .then { receipt.emit("paid") }
            .expectNext("paid").expectComplete().verify(timeout)

        assertEquals(listOf("total", "commit", "receipt"), logs.filter { it.event == StepEvent.START }.map { it.step })
        assertTrue(logs.all { it.correlationId == "checkout-1" })
    }

    @Test
    fun `подписка запускает шаги по очереди и передаёт финалу обогащённое состояние`() {
        val calls = mutableListOf<String>()
        val logs = mutableListOf<StepLog>()
        val effect = TestPublisher.create<Void>()
        val chain = patterns(logs).chain(
            "purchase", listOf(
                Step.check<Int>("verify") { calls += "verify $it" },
                Step.mono("read", call = { original ->
                    Mono.deferContextual {
                        calls += "read $original ${ExecutionContext.current(it)?.correlationId} ${it.get<String>("tenant")}"
                        Mono.just(10)
                    }
                }, enrich = Int::plus),
                Step.optional(
                    "cache",
                    call = { Mono.empty<Int>() },
                    enrich = { current, value -> current + (value ?: 20) }),
                Step.effect("commit") { state ->
                    calls += "commit $state"
                    effect.mono()
                }
            ), replyName = "respond") { state ->
            calls += "respond $state"
            state
        }
        val result = chain.execute(1, "request-1").contextWrite { it.put("tenant", "shop") }
        assertEquals(emptyList<String>(), calls)

        StepVerifier.create(result)
            .then { assertEquals(listOf("verify 1", "read 1 request-1 shop", "commit 31"), calls) }
            .then { effect.complete() }
            .expectNext(31).expectComplete().verify(timeout)
        assertEquals("respond 31", calls.last())
        assertEquals(StepEvent.EMPTY, logs.last { it.step == "cache" }.event)
    }

    @Test
    fun `ошибка пустого обязательного порта отличается от пустого ответа финала`() {
        val chain = patterns().chain(
            "required", listOf(
                Step.mono<Int, Int>(
                    "read", call = { Mono.empty() }, recover = { _, failure -> throw failure },
                    enrich = Int::plus
                )
            )
        ) { error("После ошибки не должно быть ответа") }
        StepVerifier.create(chain.execute(1)).expectErrorSatisfies {
            assertEquals("STEP_RESULT_REQUIRED", FailureReport.from(it).code)
            assertEquals(
                listOf("read", "read", "required"),
                (it as FlowFailure).frames.map { frame -> frame.operation })
        }.verify(timeout)
        val empty = patterns().chain<Int, Int>("empty", emptyList()) { null }
        StepVerifier.create(empty.execute(1)).expectComplete().verify(timeout)
    }

    @Test
    fun `локальное восстановление срабатывает после повторов и не перехватывает следующий шаг`() {
        val logs = mutableListOf<StepLog>()
        val error = IllegalStateException("Порт недоступен")
        val later = IllegalArgumentException("Следующий шаг ошибся")
        var attempts = 0
        var recovered = 0
        val chain = patterns(logs).chain(
            "recover", listOf(
                Step.mono<Int, Int>("read", retry = StepRetry.readOnly { it === error }, call = {
                    attempts++
                    Mono.error(error)
                }, recover = { state, failure ->
                    assertSame(error, failure.cause)
                    assertEquals("read", failure.frames.last().operation)
                    assertEquals(3, attempts)
                    recovered++
                    state + 1
                }, enrich = Int::plus),
                Step.check("validate-next") { value ->
                    assertEquals(2, value)
                    throw later
                }
            ), reply = { it })

        StepVerifier.withVirtualTime { chain.execute(1) }
            .thenAwait(Duration.ofSeconds(1)).expectErrorSatisfies {
                assertSame(later, FailureReport.originalCause(it))
                assertTrue((it as FlowFailure).frames.any { frame -> frame.operation == "validate-next" })
            }.verify(timeout)
        assertEquals(1, recovered)
        assertEquals(2, logs.count { it.event == StepEvent.RETRY })
        assertEquals(
            listOf(StepEvent.START, StepEvent.RETRY, StepEvent.RETRY, StepEvent.ERROR),
            logs.filter { it.step == "read" }.map { it.event })
    }

    @Test
    fun `ошибка обогащения не запускает повтор порта и локальное восстановление`() {
        val error = IllegalStateException("Неверные данные")
        var reads = 0
        val chain = patterns().chain(
            "enrich", listOf(
                Step.mono<Int, Int>(
                    "load",
                    retry = StepRetry.readOnly { true },
                    call = {
                        reads++
                        Mono.just(1)
                    },
                    recover = { _, _ -> error("Ошибка обогащения не относится к порту") },
                    enrich = { _, _ -> throw error })
            ), reply = { it })

        StepVerifier.create(chain.execute(0)).expectErrorSatisfies {
            assertSame(error, FailureReport.originalCause(it))
            assertTrue((it as FlowFailure).frames.any { frame -> frame.operation == "load" })
        }.verify(timeout)
        assertEquals(1, reads)
    }

    @Test
    fun `отмена доходит до текущего Mono и останавливает цепочку`() {
        val input = TestPublisher.create<Int>()
        val logs = mutableListOf<StepLog>()
        val chain = patterns(logs).chain(
            "cancel", listOf(
            Step.mono<Int, Int>("read", call = { input.mono() }, enrich = Int::plus),
            Step.check("next") { error("Отмена должна остановить цепочку") }
        )) { error("Отмена должна пропустить ответ") }

        StepVerifier.create(chain.execute(1)).then { input.assertSubscribers() }.thenCancel().verify(timeout)
        input.assertCancelled()
        assertEquals(listOf("read"), logs.filter { it.event == StepEvent.CANCEL }.map { it.step })
    }

    @Test
    fun `Flux отдаёт обогащённый DTO по запросу и передаёт отмену порту`() {
        val demand = AtomicLong()
        var cancelled = false
        val replies = mutableListOf<Int>()
        val chain = patterns().chain(
            "stream", listOf(
            Step.stream("items", call = { _: Int ->
                Flux.range(1, 100).doOnRequest { demand.addAndGet(it) }.doOnCancel { cancelled = true }
            }, enrich = Int::plus),
            Step.check("check") { assertTrue(it > 10) }
        )) { state ->
            replies += state
            state
        }

        StepVerifier.create(chain.executeStream(10), 0)
            .then { assertEquals(0L, demand.get()) }
            .thenRequest(1).expectNext(11)
            .then {
                assertEquals(1L, demand.get())
                assertEquals(listOf(11), replies)
            }
            .thenCancel().verify(timeout)
        assertTrue(cancelled)
        StepVerifier.create(chain.execute(10)).expectErrorSatisfies {
            assertEquals("CHAIN_STREAM_REQUIRED", FailureReport.from(it).code)
        }.verify(timeout)
    }

    @Test
    fun `поток пропускает пустую ветку и передаёт ранее полученный элемент перед ошибкой`() {
        val error = IllegalArgumentException("Поток остановлен")
        val chain = patterns().chain(
            "many", listOf(
                Step.stream<Int, Int>("read", call = { state ->
                    if (state < 0) Flux.empty<Int>() else Flux.just(5).concatWith(Flux.error<Int>(error))
                }, enrich = Int::plus)
            ), reply = { it })

        StepVerifier.create(chain.executeAll(Flux.just(-1, 1, 10))).expectNext(6).expectErrorSatisfies {
            assertSame(error, FailureReport.originalCause(it))
            assertEquals(listOf("read", "read", "many"), (it as FlowFailure).frames.map { frame -> frame.operation })
        }.verify(timeout)
    }

    private fun patterns(logs: MutableList<StepLog> = mutableListOf()): BlueprintPatterns = BlueprintPatterns(
        StepExecutor(observer = { logs += it }),
        BlueprintStarterProperties(RetrySettings(maxRetries = 2, firstBackoff = Duration.ofMillis(10), jitter = 0.0)),
        BlueprintRetryClassifier { false }
    )
}
