package pers.yurvnick.reactive.blueprint.shop.adapter.kafka

import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseCommand
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.MockConsumer
import org.apache.kafka.clients.consumer.OffsetResetStrategy
import org.apache.kafka.common.TopicPartition
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import reactor.core.publisher.Mono
import reactor.test.StepVerifier
import reactor.test.publisher.TestPublisher
import java.time.Duration

class KafkaInFlightDeliveriesTest {
    @Test
    fun `отзыв партиции отменяет работу прежнего владельца без успешного завершения`() {
        val deliveries = KafkaInFlightDeliveries()
        val previous = MockConsumer<String, PurchaseCommand>(OffsetResetStrategy.EARLIEST)
        val current = MockConsumer<String, PurchaseCommand>(OffsetResetStrategy.EARLIEST)
        val partition = TopicPartition(COMMANDS, 0)
        val record = ConsumerRecord(COMMANDS, 0, 0L, "event-1", PurchaseCommand("order-1", "book", 1))
        val previousWork = TestPublisher.create<Void>()
        val currentWork = TestPublisher.create<Void>()
        val oldResult = deliveries.track(previous, record) { previousWork.mono() }.materialize()
        val newResult = deliveries.track(current, record) { currentWork.mono() }.materialize()

        StepVerifier.create(Mono.zip(oldResult, newResult))
            .then {
                previousWork.assertSubscribers()
                currentWork.assertSubscribers()
                deliveries.cancel(previous, listOf(partition))
                previousWork.assertCancelled()
                currentWork.assertNotCancelled()
                currentWork.complete()
            }
            .assertNext { signals ->
                assertTrue(signals.t1.isOnError)
                assertTrue(signals.t2.isOnComplete)
            }
            .expectComplete().verify(Duration.ofSeconds(2))
    }
}
