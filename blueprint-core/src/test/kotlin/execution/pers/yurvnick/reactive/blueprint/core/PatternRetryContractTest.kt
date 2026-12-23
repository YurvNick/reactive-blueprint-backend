package pers.yurvnick.reactive.blueprint.core

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Test
import reactor.core.publisher.Flux
import reactor.core.publisher.Mono
import reactor.test.StepVerifier
import java.time.Duration

class PatternRetryContractTest {
    private val delay = Duration.ofSeconds(1)
    private val retry = RetryPolicy(1, delay, { it is TemporaryOutage }, jitter = 0.0)

    @Test
    fun `inbox повторяет атомарную запись с тем же ключом до подтверждения`() {
        val records = mutableListOf<StepLog>()
        val keys = mutableListOf<String>()
        val flow = DeliveryFlow(
            "покупки",
            Inbox<String> { event ->
                keys += event.eventId
                if (keys.size == 1) Mono.error(TemporaryOutage()) else Mono.just(false)
            },
            { error("Дубликат не должен отправляться в очередь ошибок") },
            { false },
            StepExecutor(observer = records::add),
            inboxRetry = retry
        )
        var acknowledgements = 0
        StepVerifier.withVirtualTime {
            ExecutionContext("trace-42").propagate(
                flow.handle(Delivery("покупка-42", "команда")) {
                    Mono.fromRunnable { acknowledgements++ }
                }
            )
        }.expectSubscription()
            .then { assertEquals(0, acknowledgements) }
            .thenAwait(delay)
            .expectNext(DeliveryResult.DUPLICATE)
            .verifyComplete()

        assertEquals(listOf("покупка-42", "покупка-42"), keys)
        assertEquals(1, acknowledgements)
        assertEquals("trace-42", records.single { it.event == StepEvent.RETRY }.correlationId)
    }

    @Test
    fun `outbox формирует событие один раз и повторяет только фиксацию транзакции`() {
        var builds = 0
        val received = mutableListOf<OutboxEvent<String>>()
        val outbox = TransactionalOutbox(
            AtomicOutboxWrite<String, String> { _, event ->
                received += event
                if (received.size == 1) Mono.error(TemporaryOutage()) else Mono.empty()
            },
            { command -> OutboxEvent("заказ-${++builds}", command) },
            StepExecutor(observer = {}),
            commitRetry = retry
        )
        StepVerifier.withVirtualTime { outbox.append("команда") }
            .expectSubscription().thenAwait(delay)
            .assertNext { emitted ->
                assertEquals(2, received.size)
                received.forEach { assertSame(it, emitted) }
            }.verifyComplete()
        assertEquals(1, builds)
    }

    @Test
    fun `повтор отметки outbox не публикует событие второй раз`() {
        val calls = mutableListOf<String>()
        val event = OutboxEvent("создан-42", "покупка")
        val store = object : PendingOutbox<String> {
            override fun pending(limit: Int) = Flux.just(event)

            override fun markSent(id: String): Mono<Void> {
                calls += "отметить:$id"
                return if (calls.size == 2) Mono.error(TemporaryOutage()) else Mono.empty()
            }
        }
        val relay = OutboxRelay(store, { row ->
            Mono.fromRunnable { calls += "отправить:${row.id}" }
        }, StepExecutor(observer = {}), markSentRetry = retry)

        StepVerifier.withVirtualTime { relay.drain(10) }
            .expectSubscription().thenAwait(delay)
            .expectNext(event.id).verifyComplete()
        assertEquals(listOf("отправить:создан-42", "отметить:создан-42", "отметить:создан-42"), calls)
    }

    @Test
    fun `сага повторяет безопасную компенсацию и не повторяет подтверждённый отказ`() {
        val calls = mutableListOf<String>()
        var releases = 0
        val saga = Saga(
            "покупка", listOf(
            SagaAction<String>("создать", { Mono.just(it) }, {
                Mono.fromRunnable { calls += "отменить заказ" }
            }),
            SagaAction("зарезервировать", { Mono.just(it) }, {
                Mono.defer {
                    calls += "снять резерв"
                    if (++releases == 1) Mono.error(TemporaryOutage()) else Mono.empty()
                }
            }, compensationRetry = retry),
            SagaAction("оплатить", {
                calls += "оплатить"
                Mono.error(SagaRejected("ОПЛАТА_ОТКЛОНЕНА"))
            }, applyRetry = RetryPolicy(1, delay, { true }, jitter = 0.0))
        ), StepExecutor(observer = {})
        )

        StepVerifier.withVirtualTime { saga.run("покупка-42") }
            .expectSubscription().thenAwait(delay)
            .expectErrorSatisfies {
                val failure = it as FlowFailure
                assertEquals("ОПЛАТА_ОТКЛОНЕНА", (failure.cause as SagaRejected).code)
                assertEquals("COMPENSATED", failure.frames.first { f -> f.component == "saga" }.code)
            }.verify()
        assertEquals(listOf("оплатить", "снять резерв", "снять резерв", "отменить заказ"), calls)
    }

    @Test
    fun `сага не компенсирует подтверждённые операции при неизвестном результате последнего шага`() {
        var calls = 0
        val saga = Saga(
            "покупка", listOf(
            SagaAction<String>("зарезервировать", { Mono.just(it) }, {
                error("При неизвестном результате резерв пока сохраняется")
            }),
            SagaAction("оплатить", {
                calls++
                Mono.error(TemporaryOutage())
            }, applyRetry = retry)
        ), StepExecutor(observer = {})
        )

        StepVerifier.withVirtualTime { saga.run("покупка-42") }
            .expectSubscription().thenAwait(delay)
            .expectErrorSatisfies {
                val failure = it as FlowFailure
                assertEquals("RECONCILIATION_REQUIRED", failure.frames.first { f -> f.component == "saga" }.code)
            }.verify()
        assertEquals(2, calls)
    }

    @Test
    fun `повтор чтения статуса входит в общий дедлайн опроса`() {
        var calls = 0
        StepVerifier.withVirtualTime {
            Polling(delay, Duration.ofMillis(500), readRetry = retry).until({
                calls++
                Mono.error<Boolean>(TemporaryOutage())
            }, { it })
        }.expectSubscription().thenAwait(Duration.ofMillis(500))
            .expectError(java.util.concurrent.TimeoutException::class.java)
            .verify()
        assertEquals(1, calls)
    }

    private class TemporaryOutage : RuntimeException("Временная недоступность порта")

    @Test
    fun `outbox с квитанцией различает пустой ответ порта и подтвержденный повтор`() {
        val steps = StepExecutor(observer = {})
        val scenario = TransactionalOutboxResult<String, String, Boolean>(
            commit = { id, event ->
                check(id == event.id)
                if (id == "без-квитанции") Mono.empty() else Mono.just(false)
            },
            eventFor = { id -> OutboxEvent(id, "покупка") },
            steps = steps
        )

        StepVerifier.create(scenario.append("без-квитанции"))
            .expectErrorSatisfies {
                assertEquals(
                    listOf("commit-domain-and-event", "outbox-write"),
                    (it as FlowFailure).frames.takeLast(2).map(ErrorFrame::operation)
                )
            }
            .verify()
        StepVerifier.create(scenario.append("повтор"))
            .expectNext(false)
            .verifyComplete()
    }

}
