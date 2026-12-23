package pers.yurvnick.reactive.blueprint.starter

import pers.yurvnick.reactive.blueprint.core.Delivery
import pers.yurvnick.reactive.blueprint.core.DeliveryResult
import pers.yurvnick.reactive.blueprint.core.FailureReport
import pers.yurvnick.reactive.blueprint.core.FlowBlock
import pers.yurvnick.reactive.blueprint.core.OutboxEvent
import pers.yurvnick.reactive.blueprint.core.PendingOutbox
import pers.yurvnick.reactive.blueprint.core.StepExecutor
import pers.yurvnick.reactive.blueprint.core.StepLog
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import reactor.core.publisher.Flux
import reactor.core.publisher.Mono
import reactor.test.StepVerifier
import reactor.test.publisher.TestPublisher
import java.time.Duration

class PatternBlockCompositionTest {
    private val timeout = Duration.ofSeconds(2)

    @Test
    fun `блок доставки ждёт транзакцию outbox в сервисе inbox перед итоговым результатом`() {
        val commit = TestPublisher.create<Boolean>()
        val calls = mutableListOf<String>()
        val recipeLogs = mutableListOf<StepLog>()
        val serviceLogs = mutableListOf<StepLog>()
        val recipes = patterns(recipeLogs)
        val services = patterns(serviceLogs)
        val outbox = recipes.outboxResult(
            commit = { payload: String, event: OutboxEvent<String> ->
                calls += "commit:$payload:${event.id}"
                commit.mono()
            },
            eventFor = { payload -> OutboxEvent("completed-$payload", payload) }
        )
        val inbox = recipes.service(
            "command-inbox",
            outbox.asBlock("store-command") { delivery: Delivery<String> -> delivery.payload },
            FlowBlock.sync("normalize-command") { delivery: Delivery<String> ->
                delivery.copy(payload = delivery.payload.trim())
            }
        )
        val delivery = recipes.delivery(
            "commands-inbox",
            inbox = inbox.asBlock("command-inbox-service"),
            deadLetters = { error("Записанная команда не уходит в DLQ") },
            deadLetterReport = { null }
        )
        val service = services.service(
            "kafka-command",
            FlowBlock.sync<DeliveryState, DeliveryResult>("finish") { state ->
                calls += "finish"
                checkNotNull(state.result)
            },
            delivery.asBlock("delivery").inState("apply-command", DeliveryState::record) { state, result ->
                state.copy(result = result)
            }
        )
        val result = service.execute(DeliveryState(Delivery("record-1", " order-1 ")), "kafka-record-1")

        assertEquals(emptyList<String>(), calls)
        StepVerifier.create(result)
            .then { assertEquals(listOf("commit:order-1:completed-order-1"), calls) }
            .then { commit.emit(true) }
            .expectNext(DeliveryResult.APPLIED)
            .expectComplete().verify(timeout)
        assertEquals(listOf("commit:order-1:completed-order-1", "finish"), calls)
        assertTrue(recipeLogs.isEmpty())
        assertTrue(serviceLogs.any { it.step == "commit-domain-and-event" })
        assertTrue(serviceLogs.any { it.step == "inbox-result" })
        assertTrue(serviceLogs.any { it.step == "normalize-command" })
        assertTrue(serviceLogs.all { it.correlationId == "kafka-record-1" })
    }

    @Test
    fun `блок доставки продолжает сервис только после DLQ и оставляет технический сбой вызывающему`() {
        val broker = TestPublisher.create<Void>()
        val calls = mutableListOf<String>()
        val invalid = IllegalArgumentException("Некорректная команда")
        val unavailable = IllegalStateException("Хранилище недоступно")
        val patterns = patterns()
        val delivery = patterns.delivery(
            "commands-inbox",
            inbox = { record: Delivery<String> -> Mono.error(if (record.eventId == "invalid") invalid else unavailable) },
            deadLetters = { letter ->
                calls += "dlq:${letter.eventId}"
                broker.mono()
            },
            classifyAsPoison = { failure -> FailureReport.originalCause(failure) === invalid }
        )
        val service = patterns.service(
            "kafka-command",
            FlowBlock.sync<DeliveryState, DeliveryResult>("finish") { state ->
                calls += "finish:${state.record.eventId}"
                checkNotNull(state.result)
            },
            delivery.asBlock("delivery").inState("apply-command", DeliveryState::record) { state, result ->
                state.copy(result = result)
            }
        )

        StepVerifier.create(service.execute(DeliveryState(Delivery("offline", "order"))))
            .expectErrorSatisfies { assertSame(unavailable, FailureReport.originalCause(it)) }
            .verify(timeout)
        assertEquals(emptyList<String>(), calls)

        StepVerifier.create(service.execute(DeliveryState(Delivery("invalid", "order"))))
            .then { assertEquals(listOf("dlq:invalid"), calls) }
            .then { broker.complete() }
            .expectNext(DeliveryResult.DEAD_LETTERED)
            .expectComplete().verify(timeout)
        assertEquals(listOf("dlq:invalid", "finish:invalid"), calls)
    }

    @Test
    fun `потоковый сервис outbox в блоке ждёт брокер и отметку перед выдачей результата`() {
        val broker = TestPublisher.create<Void>()
        val marked = TestPublisher.create<Void>()
        val calls = mutableListOf<String>()
        val recipes = patterns()
        val relay = recipes.relay(
            object : PendingOutbox<String> {
                override fun pending(limit: Int) = Flux.just(
                    OutboxEvent("event-42", "first"),
                    OutboxEvent("event-43", "second")
                )

                override fun markSent(id: String): Mono<Void> {
                    calls += "mark:$id"
                    return if (id == "event-42") marked.mono() else Mono.empty()
                }
            },
            publish = { event ->
                calls += "publish:${event.id}"
                if (event.id == "event-42") broker.mono() else Mono.empty()
            }
        )
        val publication = recipes.service(
            "publication",
            FlowBlock.sync<PublishState, String>("read-event-id") { state -> checkNotNull(state.eventId) },
            relay.asBlock("relay").inState("publish-outbox", PublishState::limit) { state, id ->
                state.copy(eventId = id)
            }
        )
        val service = recipes.service(
            "outbox-worker",
            FlowBlock.sync<PublishState, String>("finish") { state ->
                val id = checkNotNull(state.eventId)
                calls += "finish:$id"
                id
            },
            publication.asBlock("publication-service").inState("run-publication", { it }) { state: PublishState, id ->
                state.copy(eventId = id)
            }
        )
        val initial = PublishState(limit = 10)
        val results = service.executeStream(initial)

        StepVerifier.create(service.execute(initial))
            .expectErrorSatisfies { assertEquals("CHAIN_STREAM_REQUIRED", FailureReport.from(it).code) }
            .verify(timeout)
        assertEquals(emptyList<String>(), calls)
        StepVerifier.create(results, 0)
            .thenRequest(1)
            .then { assertEquals(listOf("publish:event-42"), calls) }
            .then { broker.complete() }
            .then { assertEquals(listOf("publish:event-42", "mark:event-42"), calls) }
            .then { marked.complete() }
            .expectNext("event-42")
            .thenRequest(1)
            .expectNext("event-43")
            .expectComplete().verify(timeout)
        assertEquals(listOf(
            "publish:event-42", "mark:event-42", "finish:event-42",
            "publish:event-43", "mark:event-43", "finish:event-43"
        ), calls)
    }

    private fun patterns(logs: MutableList<StepLog> = mutableListOf()): BlueprintPatterns = BlueprintPatterns(
        StepExecutor(observer = { logs += it }),
        BlueprintStarterProperties(),
        BlueprintRetryClassifier { false }
    )

    private data class DeliveryState(val record: Delivery<String>, val result: DeliveryResult? = null)
    private data class PublishState(val limit: Int, val eventId: String? = null)
}
