package pers.yurvnick.reactive.blueprint.shop.adapter.kafka

import org.springframework.kafka.core.KafkaTemplate
import org.springframework.stereotype.Component
import pers.yurvnick.reactive.blueprint.core.DeadLetter
import pers.yurvnick.reactive.blueprint.core.OutboxEvent
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseResult
import reactor.core.publisher.Mono
import reactor.core.scheduler.Schedulers

/** Реактивные границы отправки в Kafka для доставки и outbox. */
@Component
internal class PurchaseKafkaPublisher(
    private val producer: KafkaTemplate<Any, Any>
) {
    /** Отправляет отклонённое сообщение в DLQ и ждёт подтверждения брокера. */
    fun publishDeadLetter(letter: DeadLetter): Mono<Void> =
        publish(DEAD_LETTERS, letter.eventId, letter)

    /** Отправляет результат, сохраняя исходный идентификатор события при повторе outbox. */
    fun publishResult(event: OutboxEvent<PurchaseResult>): Mono<Void> =
        publish(RESULTS, event.id, event.payload)

    private fun publish(topic: String, key: String, payload: Any): Mono<Void> =
        Mono.fromFuture { producer.send(topic, key, payload) }
            .subscribeOn(Schedulers.boundedElastic())
            .then()
}
