package pers.yurvnick.reactive.blueprint.core

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import reactor.core.publisher.Mono
import reactor.test.StepVerifier
import reactor.test.publisher.TestPublisher
import java.time.Duration
import java.util.concurrent.atomic.AtomicInteger

class ExecutionContractTest {
    @Test
    @DisplayName("К исходной причине последовательно добавляются кадры адаптера, шага и цепочки")
    fun `one cause acquires adapter step and flow frames in order`() {
        val root = IllegalStateException("Driver connection contains sensitive details")
        val steps = StepExecutor(observer = {})
        val result = steps.flow("create-order") {
            steps.run("create-order", "save") {
                integration<String>("postgres", "insert", { "08001" }) { Mono.error(root) }
            }
        }

        StepVerifier.create(result).expectErrorSatisfies {
            val failure = it as FlowFailure
            assertSame(root, failure.cause)
            assertEquals(
                listOf(
                    ErrorFrame("postgres", "insert", "08001"),
                    ErrorFrame("step", "save", "STEP_FAILED"),
                    ErrorFrame("flow", "create-order", "FLOW_FAILED")
                ),
                failure.frames
            )
        }.verify()
    }

    @Test
    @DisplayName("Уровень журнала зависит от события, корреляция сохраняется при смене планировщика")
    fun `policy resolves per event and correlates after a scheduler hop`() {
        val records = mutableListOf<StepLog>()
        val policy = LoggingPolicy(
            flows = mapOf("workflow" to mapOf(StepEvent.START to LogLevel.INFO, StepEvent.SUCCESS to LogLevel.WARN)),
            steps = mapOf(("workflow" to "lookup") to mapOf(StepEvent.SUCCESS to LogLevel.OFF))
        )
        val step = StepExecutor(policy, records::add).run("workflow", "lookup") {
            Mono.delay(Duration.ofMillis(1)).thenReturn("lookup-result")
        }
        assertEquals(emptyList<StepLog>(), records)
        StepVerifier.create(ExecutionContext("trace-42").propagate(step))
            .expectNext("lookup-result").verifyComplete()
        assertEquals(listOf(StepEvent.START), records.map { it.event })
        assertEquals(LogLevel.INFO, records.single().level)
        assertEquals("trace-42", records.single().correlationId)
    }

    @Test
    @DisplayName("Пустое завершение и отмена видны в журнале шага")
    fun `empty complete and cancellation are observable outcomes`() {
        val records = mutableListOf<StepLog>()
        val steps = StepExecutor(observer = records::add)
        StepVerifier.create(steps.run<String>("flow", "empty") { Mono.empty() }).verifyComplete()
        StepVerifier.create(steps.run<String>("flow", "pending") { Mono.never() })
            .thenCancel().verify()
        assertEquals(
            listOf(StepEvent.START, StepEvent.EMPTY, StepEvent.START, StepEvent.CANCEL),
            records.map { it.event })
    }

    @Test
    @DisplayName("Отказ строки не скрывает другие отказы и успешные строки")
    fun `independent failure cannot suppress another failure or an accepted item`() {
        val steps = IndependentResults(StepExecutor(observer = {}))
        val operations = listOf(
            Operation<String>("email") { Mono.error(IllegalArgumentException()) },
            Operation<String>("quantity") { Mono.error(IllegalArgumentException()) },
            Operation("address") { Mono.just("accepted") }
        )
        StepVerifier.create(steps.collect("validation", operations, concurrency = 2))
            .assertNext { outcomes ->
                assertEquals(listOf("email", "quantity", "address"), outcomes.map { it.operation })
                assertEquals(2, outcomes.filterIsInstance<Outcome.Rejected>().size)
                assertEquals(Outcome.Accepted("address", "accepted"), outcomes.last())
            }.verifyComplete()
    }

    @Test
    @DisplayName("Пачка сохраняет порядок, ограничивает параллелизм и отмечает пустую строку")
    fun `batch preserves order with bounded concurrency and reports a missing row value`() {
        val first = TestPublisher.create<String>()
        val started = mutableListOf<String>()
        val operations = listOf(
            Operation("first") { started += "first"; first.mono() },
            Operation("second") { started += "second"; Mono.just("ready") },
            Operation<String>("third") { started += "third"; Mono.empty() }
        )
        val batch = IndependentResults(StepExecutor(observer = {}))
        val report = batch.collect("import", operations, concurrency = 2)

        assertEquals(emptyList<String>(), started)
        StepVerifier.create(report)
            .then { assertEquals(listOf("first", "second"), started) }
            .then { first.emit("sent") }
            .expectNext(
                listOf(
                    Outcome.Accepted("first", "sent"),
                    Outcome.Accepted("second", "ready"),
                    Outcome.Rejected("third", listOf(ErrorFrame("step", "third", "VALUE_REQUIRED")))
                )
            ).expectComplete().verify(Duration.ofSeconds(2))
        assertEquals(listOf("first", "second", "third"), started)
    }

    @Test
    @DisplayName("Повтор использует экспоненциальную задержку и сохраняет корреляцию в журнале")
    fun `retry schedules two attempts with exponential backoff and emits correlated retry logs`() {
        val attempts = AtomicInteger()
        val records = mutableListOf<StepLog>()
        val policy = RetryPolicy(2, Duration.ofSeconds(1), { it is IllegalStateException }, jitter = 0.0)
        StepVerifier.withVirtualTime {
            ExecutionContext("retry-trace").propagate(
                policy.step(StepExecutor(observer = records::add), "http", "get", Effect.READ_ONLY) {
                    if (attempts.incrementAndGet() < 3) Mono.error(IllegalStateException("temporary"))
                    else Mono.just("ok")
                }
            )
        }.expectSubscription().expectNoEvent(Duration.ofMillis(2_999))
            .thenAwait(Duration.ofMillis(1)).expectNext("ok").verifyComplete()

        assertEquals(3, attempts.get())
        assertEquals(
            listOf("retry-trace", "retry-trace"),
            records.filter { it.event == StepEvent.RETRY }.map { it.correlationId })
    }

    @Test
    @DisplayName("Политика отклоняет повтор неидемпотентной операции")
    fun `retry refuses a non-idempotent effect at declaration`() {
        val policy = RetryPolicy(2, Duration.ofMillis(1), { true })
        assertThrows(IllegalArgumentException::class.java) {
            policy.execute(Effect.NON_IDEMPOTENT, { Mono.just("charge") })
        }
    }

    @Test
    @DisplayName("Постоянная ошибка передаётся без повторной подписки")
    fun `retry forwards an unmatched failure without subscribing again`() {
        val attempts = AtomicInteger()
        val rejection = IllegalArgumentException("permanent")
        val policy = RetryPolicy(2, Duration.ofMillis(1), { it is IllegalStateException })
        StepVerifier.create(policy.execute<String>(Effect.READ_ONLY, {
            attempts.incrementAndGet()
            Mono.error(rejection)
        })).expectErrorSatisfies { assertSame(rejection, it) }.verify()
        assertEquals(1, attempts.get())
    }
}
