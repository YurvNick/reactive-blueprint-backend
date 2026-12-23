package pers.yurvnick.reactive.blueprint.core

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import reactor.core.publisher.Flux
import reactor.core.publisher.Mono
import reactor.test.StepVerifier
import reactor.test.publisher.TestPublisher
import java.time.Duration

class DeliveryContractsTest {
    private val steps = StepExecutor(observer = {})
    private val event = Delivery("evt-1", "order")
    private val poison = IllegalArgumentException("invalid")

    @Test
    @DisplayName("Источник подтверждается после подтверждения публикации в очередь ошибок")
    fun `poison record follows broker confirmation before source acknowledgement`() {
        val calls = mutableListOf<String>()
        val broker = TestPublisher.create<Void>()
        val flow = DeliveryFlow(
            "orders", Inbox<String> { Mono.error(poison) },
            { letter -> calls += letter.eventId; broker.mono() },
            { it.cause === poison }, steps
        )

        StepVerifier.create(flow.handle(event) { Mono.fromRunnable { calls += "ack" } })
            .then { assertEquals(listOf("evt-1"), calls) }
            .then { broker.complete() }
            .expectNext(DeliveryResult.DEAD_LETTERED)
            .verifyComplete()
        assertEquals(listOf("evt-1", "ack"), calls)
    }

    @Test
    @DisplayName("При сбое DLQ сохраняются оба диагностических пути, источник не подтверждается")
    fun `DLQ failure preserves both diagnostic paths and leaves source unacknowledged`() {
        var acknowledged = false
        val brokerDown = IllegalStateException("no broker acknowledgement")
        val flow = DeliveryFlow(
            "orders", Inbox<String> { Mono.error(poison) },
            { Mono.error(brokerDown) }, { true }, steps
        )
        StepVerifier.create(flow.handle(event) { Mono.fromRunnable { acknowledged = true } })
            .expectErrorSatisfies {
                val failure = it as FlowFailure
                assertEquals(
                    listOf("apply-once", "publish-dlq", "orders"),
                    failure.frames.filter { it.component != "operation" }.map { it.operation })
            }.verify()
        assertFalse(acknowledged)
    }

    @Test
    @DisplayName("Дубликаты подтверждаются без публикации в DLQ")
    fun `duplicates are acknowledged without invoking DLQ`() {
        val flow = DeliveryFlow(
            "orders", Inbox<String> { Mono.just(false) },
            { error("duplicate is an expected result") }, { true }, steps
        )
        StepVerifier.create(flow.handle(event) { Mono.empty() })
            .expectNext(DeliveryResult.DUPLICATE).verifyComplete()
    }

    @Test
    @DisplayName("Ошибка вызова ack сохраняет кадры шага и не запускает DLQ")
    fun `throwing ack supplier preserves step frames and never invokes DLQ`() {
        val flow = DeliveryFlow(
            "orders", Inbox<String> { Mono.just(true) },
            { error("ack failures belong to the transport") }, { true }, steps
        )
        StepVerifier.create(flow.handle(event) { error("ack failed before returning a publisher") })
            .expectErrorSatisfies { assertEquals("acknowledge", (it as FlowFailure).frames[1].operation) }.verify()
    }

    @Test
    @DisplayName("Отметка готова после подтверждения брокера, идентификатор возвращается после отметки")
    fun `relay waits for broker confirmation before marking and emits ID after mark completes`() {
        val row = OutboxEvent("event-42", "order")
        val broker = TestPublisher.create<Void>()
        val marked = TestPublisher.create<Void>()
        val calls = mutableListOf<String>()
        val store = object : PendingOutbox<String> {
            override fun pending(limit: Int) = Flux.just(row)
            override fun markSent(id: String): Mono<Void> {
                calls += "mark:$id"
                return marked.mono()
            }
        }
        val relay = OutboxRelay(store, { event ->
            calls += "publish:${event.id}"
            broker.mono()
        }, steps)
        val draining = relay.drain(10).doOnNext { calls += "emit:$it" }

        assertEquals(emptyList<String>(), calls)
        StepVerifier.create(draining)
            .then { assertEquals(listOf("publish:event-42"), calls) }
            .then { broker.complete() }
            .then { assertEquals(listOf("publish:event-42", "mark:event-42"), calls) }
            .then { marked.complete() }
            .expectNext("event-42")
            .expectComplete().verify(Duration.ofSeconds(2))
        assertEquals(listOf("publish:event-42", "mark:event-42", "emit:event-42"), calls)
    }

    @Test
    @DisplayName("После сбоя отметки событие публикуется снова с тем же идентификатором")
    fun `relay republishes with the same event ID after mark-sent failure`() {
        val row = OutboxEvent("event-42", "order")
        var failMark = true
        var sent = false
        val store = object : PendingOutbox<String> {
            override fun pending(limit: Int) = if (sent) Flux.empty() else Flux.just(row)
            override fun markSent(id: String): Mono<Void> = Mono.fromRunnable {
                if (failMark) error("mark failed")
                sent = true
            }
        }
        val published = mutableListOf<String>()
        val relay = OutboxRelay(store, { Mono.fromRunnable { published += it.id } }, steps)
        StepVerifier.create(relay.drain(10)).verifyError(FlowFailure::class.java)
        failMark = false
        StepVerifier.create(relay.drain(10)).expectNext(row.id).verifyComplete()
        StepVerifier.create(relay.drain(10)).verifyComplete()
        assertEquals(listOf(row.id, row.id), published)
    }
}
