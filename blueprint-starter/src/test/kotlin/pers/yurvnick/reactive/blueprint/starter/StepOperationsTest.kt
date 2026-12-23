package pers.yurvnick.reactive.blueprint.starter

import pers.yurvnick.reactive.blueprint.core.ExecutionContext
import pers.yurvnick.reactive.blueprint.core.FailureReport
import pers.yurvnick.reactive.blueprint.core.FlowBlock
import pers.yurvnick.reactive.blueprint.core.StepExecutor
import pers.yurvnick.reactive.blueprint.core.StepLog
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test
import reactor.core.publisher.Mono
import reactor.test.StepVerifier
import reactor.test.publisher.TestPublisher
import java.time.Duration

class StepOperationsTest {
    private val timeout = Duration.ofSeconds(2)
    private val patterns = BlueprintPatterns(
        StepExecutor(observer = {}),
        BlueprintStarterProperties(),
        BlueprintRetryClassifier { false }
    )

    @Test
    fun `решение запускает дочернюю запись и возвращает её результат родителю`() {
        val calls = mutableListOf<String>()
        val childLogs = mutableListOf<StepLog>()
        val childPatterns = BlueprintPatterns(
            StepExecutor(observer = { childLogs += it }),
            BlueprintStarterProperties(),
            BlueprintRetryClassifier { false }
        )
        val child = childPatterns.chain<Purchase, Purchase>(
            "store-purchase",
            listOf(
                Step.write("store", call = { state ->
                    Mono.deferContextual { context ->
                        calls += "запись ${state.total}"
                        assertEquals("purchase-1", ExecutionContext.current(context)?.correlationId)
                        assertEquals("shop", context.get<String>("tenant"))
                        Mono.just("receipt-${state.total}")
                    }
                }) { state, receipt -> state.copy(receipt = receipt) },
                Step.writeEffect("mark-complete") { Mono.fromRunnable { calls += "отметка" } }
            ),
            reply = { it }
        )
        val flow = patterns.chain<Purchase, Purchase>("purchase", listOf(
            Step.validate("validate") { require(it.quantity > 0) },
            Step.read("read-price", call = { Mono.just(120) }) { context, price -> context.copy(price = price) },
            Step.calculate("calculate-total", calculate = { it.price * it.quantity }) { context, total ->
                context.copy(total = total)
            },
            Step.enrich("add-currency") { it.copy(currency = "RUB") },
            Step.decide("decide") { it.copy(approved = it.total < 200) },
            Step.branch("if-approved", whenState = Purchase::approved, chain = child)
        ), reply = { it })
        val approved = flow.execute(Purchase(1), "purchase-1").contextWrite { it.put("tenant", "shop") }
        assertEquals(emptyList<String>(), calls)

        StepVerifier.create(flow.execute(Purchase(2)))
            .expectNext(Purchase(2, price = 120, total = 240, currency = "RUB"))
            .expectComplete().verify(timeout)
        assertEquals(emptyList<String>(), calls)

        StepVerifier.create(approved)
            .expectNext(Purchase(1, price = 120, total = 120, currency = "RUB",
                approved = true, receipt = "receipt-120"))
            .expectComplete().verify(timeout)
        assertEquals(listOf("запись 120", "отметка"), calls)
        assertEquals(emptyList<StepLog>(), childLogs)
    }

    @Test
    fun `отмена родителя доходит до порта дочерней цепочки`() {
        val port = TestPublisher.create<Int>()
        val child = patterns.chain("child", listOf(
            Step.read<Int, Int>("read", call = { port.mono() }, enrich = Int::plus)
        ), reply = { it })
        val flow = patterns.chain("parent", listOf(Step.branch("branch", { true }, child))) {
            error("После отмены ответ не формируется")
        }

        StepVerifier.create(flow.execute(1))
            .then { port.assertSubscribers() }.thenCancel().verify(timeout)
        port.assertCancelled()
    }

    @Test
    fun `ветка требует состояние от дочерней цепочки`() {
        val child = patterns.chain<Int, Int>("child", emptyList()) { null }
        val flow = patterns.chain("parent", listOf(Step.branch("branch", { true }, child)), reply = { it })

        StepVerifier.create(flow.execute(1)).expectErrorSatisfies {
            assertEquals("STEP_RESULT_REQUIRED", FailureReport.from(it).code)
        }.verify(timeout)
    }

    @Test
    fun `пустой результат обязательного блока останавливает цепочку`() {
        val lookup = FlowBlock.read<Int, Int>("lookup") { Mono.empty() }
        val service = patterns.service<Int, Int>(
            "required-result",
            blocks = listOf(Step.use("read", lookup, input = { it }, enrich = Int::plus)),
            result = Step.reply("reply") { error("Ответ возможен только после получения результата") }
        )

        StepVerifier.create(service.execute(1)).expectErrorSatisfies {
            val report = FailureReport.from(it)
            assertEquals("STEP_RESULT_REQUIRED", report.code)
            assertEquals("read", report.frames.first().operation)
        }.verify(timeout)
    }

    @Test
    fun `для повтора записи нужно разрешение на идемпотентную операцию`() {
        assertThrows(IllegalArgumentException::class.java) {
            Step.write<Int, Int>("write", retry = StepRetry.readOnly(), call = { Mono.just(1) }, enrich = Int::plus)
        }
        assertThrows(IllegalArgumentException::class.java) {
            Step.writeEffect<Int>("write", retry = StepRetry.readOnly()) { Mono.empty<Void>() }
        }
    }

    private data class Purchase(
        val quantity: Int,
        val price: Int = 0,
        val total: Int = 0,
        val currency: String? = null,
        val approved: Boolean = false,
        val receipt: String? = null
    )
}
