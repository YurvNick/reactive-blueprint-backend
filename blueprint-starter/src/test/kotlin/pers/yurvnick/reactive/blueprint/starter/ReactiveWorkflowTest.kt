package pers.yurvnick.reactive.blueprint.starter

import pers.yurvnick.reactive.blueprint.core.ExecutionContext
import pers.yurvnick.reactive.blueprint.core.FlowFailure
import pers.yurvnick.reactive.blueprint.core.StepExecutor
import pers.yurvnick.reactive.blueprint.core.StepLog
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import reactor.core.publisher.Mono
import reactor.test.StepVerifier
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference

class ReactiveWorkflowTest {
    private val timeout = Duration.ofSeconds(5)
    private val patterns = BlueprintPatterns(
        StepExecutor(observer = {}),
        BlueprintStarterProperties(RetrySettings(maxRetries = 1, firstBackoff = Duration.ofMillis(1), jitter = 0.0)),
        BlueprintRetryClassifier { false }
    )

    @Test
    fun `обычный Kotlin выполняется при каждой подписке, а ненужная ветка пропускается`() {
        val calculations = AtomicInteger()
        val writes = AtomicInteger()
        val workflow = patterns.workflow<Int, Int>("расчёт") { quantity ->
            sync("проверить количество") { require(quantity > 0) }
            val amount = sync("рассчитать сумму") {
                calculations.incrementAndGet()
                quantity * 1500
            }
            if (amount > 3000) complete("записать результат") {
                writes.incrementAndGet()
                Mono.empty()
            }
            amount
        }

        val result = workflow.execute(2)
        assertEquals(0, calculations.get())
        repeat(2) { StepVerifier.create(result).expectNext(3000).expectComplete().verify(timeout) }
        assertEquals(2, calculations.get())
        assertEquals(0, writes.get())
    }

    @Test
    fun `все ожидания сохраняют контекст подписки и учитывают явный идентификатор`() {
        val finished = AtomicReference<String>()
        val workflow = patterns.workflow<String, String>("чтение и запись") { fallback ->
            val trace = await("прочитать метаданные") {
                Mono.deferContextual { context ->
                    Mono.just("${ExecutionContext.current(context)?.correlationId}:${context.get<String>("tenant")}")
                }
            }
            val value = awaitOrNull("найти запись") {
                Mono.deferContextual<String> { context ->
                    assertEquals("магазин", context.get<String>("tenant"))
                    Mono.empty()
                }
            } ?: fallback
            complete("подтвердить") {
                Mono.deferContextual { context ->
                    Mono.fromRunnable<Void> {
                        finished.set("${ExecutionContext.current(context)?.correlationId}:${context.get<String>("tenant")}")
                    }
                }
            }
            "$trace:$value:${execution.correlationId}"
        }

        fun runWith(correlationId: String?) = ExecutionContext("из контекста").propagate(
            workflow.execute("запасное значение", correlationId).contextWrite { it.put("tenant", "магазин") }
        )

        StepVerifier.create(runWith(null)).expectNext("из контекста:магазин:запасное значение:из контекста")
            .expectComplete().verify(timeout)
        StepVerifier.create(runWith("явный")).expectNext("явный:магазин:запасное значение:явный")
            .expectComplete().verify(timeout)
        assertEquals("явный:магазин", finished.get())
    }

    @Test
    fun `вложенный workflow получает исполнитель и контекст внешнего сервиса`() {
        val nestedLogs = mutableListOf<StepLog>()
        val parentLogs = mutableListOf<StepLog>()
        val workflow = BlueprintPatterns(
            StepExecutor(observer = { nestedLogs += it }),
            BlueprintStarterProperties(),
            BlueprintRetryClassifier { false }
        ).workflow<String, String>("read-order") { order ->
            await("read") {
                Mono.deferContextual { context ->
                    Mono.just("$order:${context.get<String>("shop")}:${execution.correlationId}")
                }
            }
        }
        val service = BlueprintPatterns(
            StepExecutor(observer = { parentLogs += it }),
            BlueprintStarterProperties(),
            BlueprintRetryClassifier { false }
        ).service("sales", workflow.asBlock("order-status"))

        StepVerifier.create(service.execute("order-1", "request-1").contextWrite { it.put("shop", "north") })
            .expectNext("order-1:north:request-1").expectComplete().verify(timeout)

        assertTrue(nestedLogs.isEmpty())
        assertTrue(parentLogs.any { it.flow == "read-order" && it.step == "read" })
        assertTrue(parentLogs.all { it.correlationId == "request-1" })
    }

    @Test
    fun `пустой ответ обязательного шага сохраняет его имя и код ошибки`() {
        val workflow = patterns.workflow<String, String>("обязательное чтение") {
            await("найти покупку") { Mono.empty<String>() }
        }

        StepVerifier.create(workflow.execute("order-1")).expectErrorSatisfies { error ->
            val first = (error as FlowFailure).frames.first()
            assertEquals("найти покупку", first.operation)
            assertEquals("STEP_RESULT_REQUIRED", first.code)
        }.verify(timeout)
    }

    @Test
    fun `обычный catch получает ошибку, когда разрешённые повторы закончились`() {
        val attempts = AtomicInteger()
        val timeoutFailure = IllegalStateException("Каталог не ответил")
        val workflow = patterns.workflow<String, String>("повтор чтения") { fallback ->
            try {
                await("прочитать каталог", StepRetry.readOnly { it === timeoutFailure }) {
                    attempts.incrementAndGet()
                    Mono.error<String>(timeoutFailure)
                }
            } catch (failure: FlowFailure) {
                assertSame(timeoutFailure, failure.cause)
                assertEquals(2, attempts.get())
                fallback
            }
        }

        StepVerifier.create(workflow.execute("доступен снимок")).expectNext("доступен снимок")
            .expectComplete().verify(timeout)
    }

    @Test
    fun `отмена подписки отменяет текущее ожидание и останавливает сценарий`() {
        val started = CountDownLatch(1)
        val cancelled = CountDownLatch(1)
        val continued = AtomicBoolean()
        val workflow = patterns.workflow<String, String>("ожидание порта") { input ->
            await("прочитать покупку") {
                Mono.never<String>().doOnSubscribe { started.countDown() }.doOnCancel { cancelled.countDown() }
            }
            sync("продолжить") { continued.set(true) }
            input
        }

        StepVerifier.create(workflow.execute("order-1"))
            .then { assertTrue(started.await(timeout.toMillis(), TimeUnit.MILLISECONDS)) }
            .thenCancel().verify(timeout)
        assertTrue(cancelled.await(timeout.toMillis(), TimeUnit.MILLISECONDS))
        assertFalse(continued.get())
    }
}
