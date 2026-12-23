package pers.yurvnick.reactive.blueprint.starter

import pers.yurvnick.reactive.blueprint.core.ExecutionContext
import pers.yurvnick.reactive.blueprint.core.FlowFailure
import pers.yurvnick.reactive.blueprint.core.StepEvent
import pers.yurvnick.reactive.blueprint.core.StepExecutor
import pers.yurvnick.reactive.blueprint.core.StepLog
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Test
import org.springframework.boot.autoconfigure.AutoConfigurations
import org.springframework.boot.test.context.runner.ApplicationContextRunner
import reactor.core.publisher.Mono
import reactor.test.StepVerifier
import java.time.Duration
import java.util.function.Supplier

class BlueprintStarterComponentTest {
    private val context = ApplicationContextRunner()
        .withConfiguration(AutoConfigurations.of(BlueprintAutoConfiguration::class.java))
        .withPropertyValues(
            "blueprint.starter.retry.max-retries=1",
            "blueprint.starter.retry.first-backoff=10ms",
            "blueprint.starter.retry.jitter=0"
        )

    @Test
    fun `автоконфигурация сохраняет свой исполнитель переопределенный шаг и финальный ответ`() {
        val records = mutableListOf<StepLog>()
        val own = StepExecutor(observer = records::add)
        context.withBean(StepExecutor::class.java, Supplier { own }).run { beans ->
            assertSame(own, beans.getBean(StepExecutor::class.java))
            val factory = beans.getBean(BlueprintPatterns::class.java)
            var loads = 0
            val chain = factory.chain("component-purchase", listOf(
                Step.reactive("load", StepRetry.readOnly { it is IllegalStateException }) { state: Int ->
                    if (++loads == 1) Mono.error(IllegalStateException("Временная ошибка"))
                    else Mono.just(state + 10)
                },
                object : Step.Sync<Int>("override-validation") {
                    override fun run(context: StepContext<Int>): Int = context.state * 2
                },
                Step.effect("not-required", whenState = { it < 0 }) {
                    error("Пропускаемый шаг вызван")
                }
            ), reply = { value -> "Покупка: $value" })

            StepVerifier.withVirtualTime { ExecutionContext("request-42").propagate(chain.execute(1)) }
                .thenAwait(Duration.ofMillis(10)).expectNext("Покупка: 22")
                .expectComplete().verify(Duration.ofSeconds(5))

            assertEquals(2, loads)
            assertEquals(listOf("load"), records.filter { it.event == StepEvent.RETRY }.map { it.step })
            assertEquals("reply", records.last().step)
            assertEquals(setOf("request-42"), records.map { it.correlationId }.toSet())
        }
    }

    @Test
    fun `пустой результат шага блокирует формирование успешного ответа`() {
        context.run { beans ->
            val factory = beans.getBean(BlueprintPatterns::class.java)
            val chain = factory.chain("empty-load", listOf(Step.reactive<Int>("load") { Mono.empty() })) {
                error("Ответ сформирован после ошибки")
            }
            StepVerifier.create(chain.execute(1)).expectErrorSatisfies {
                assertEquals("STEP_RESULT_REQUIRED", (it as FlowFailure).frames.first().code)
            }.verify(Duration.ofSeconds(5))
        }
    }

    @Test
    fun `следующий эффект запускается только после возможного повтора первого`() {
        context.run { beans ->
            val factory = beans.getBean(BlueprintPatterns::class.java)
            val calls = mutableListOf<String>()
            var saves = 0
            val chain = factory.chain("save", listOf(
                Step.syncContext<Int>("prepare") { state -> state.state + 1 },
                Step.effectContext("save", StepRetry.idempotent { it is IllegalStateException }) {
                    calls += "запись ${it.state}"
                    if (++saves == 1) Mono.error(IllegalStateException("Нет подтверждения")) else Mono.empty()
                },
                Step.effect("notify") { state -> Mono.fromRunnable<Void> { calls += "уведомление $state" } }
            )) { state -> "Завершено $state" }

            StepVerifier.withVirtualTime { chain.execute(1, "явная корреляция") }
                .thenAwait(Duration.ofMillis(10)).expectNext("Завершено 2").verifyComplete()
            assertEquals(listOf("запись 2", "запись 2", "уведомление 2"), calls)
        }
    }

    @Test
    fun `стандартный классификатор выделяет сетевой отказ и недоступность сервиса`() {
        context.run { beans ->
            val classifier = beans.getBean(BlueprintRetryClassifier::class.java)
            assertEquals(true, classifier.isTransient(java.net.ConnectException()))
            assertEquals(true, classifier.isTransient(httpFailure(503)))
            assertEquals(false, classifier.isTransient(httpFailure(404)))
            assertEquals(false, classifier.isTransient(pers.yurvnick.reactive.blueprint.core.InvalidCommand("UNKNOWN_PRODUCT")))
        }
    }

    private fun httpFailure(status: Int) =
        org.springframework.web.reactive.function.client.WebClientResponseException.create(
            status, "Сбой", org.springframework.http.HttpHeaders.EMPTY, byteArrayOf(), null
        )

}
