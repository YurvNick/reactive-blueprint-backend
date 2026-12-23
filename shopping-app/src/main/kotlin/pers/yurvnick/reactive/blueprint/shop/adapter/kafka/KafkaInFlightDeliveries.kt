package pers.yurvnick.reactive.blueprint.shop.adapter.kafka

import org.apache.kafka.clients.consumer.Consumer
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.common.TopicPartition
import org.springframework.context.event.EventListener
import org.springframework.kafka.event.ConsumerStoppingEvent
import org.springframework.stereotype.Component
import reactor.core.publisher.Mono
import reactor.core.publisher.Sinks
import java.util.concurrent.ConcurrentHashMap

/** Отменяет ожидание и повторы, когда потребитель перестаёт владеть партицией. */
@Component
internal class KafkaInFlightDeliveries {
    private val active = ConcurrentHashMap<Assignment, Sinks.One<Void>>()

    fun track(consumer: Consumer<*, *>, record: ConsumerRecord<*, *>, action: () -> Mono<Void>): Mono<Void> =
        Mono.defer {
            val partition = TopicPartition(record.topic(), record.partition())
            val assignment = Assignment(consumer, partition)
            val stopped = Sinks.one<Void>()
            check(active.putIfAbsent(assignment, stopped) == null) { "В партиции $partition уже выполняется запись" }
            val revoked = stopped.asMono().then(Mono.error<Void> { KafkaPartitionRevoked(partition) })
            Mono.firstWithSignal(revoked, Mono.defer(action))
                .doOnTerminate { active.remove(assignment, stopped) }
                .doOnCancel { active.remove(assignment, stopped) }
        }

    fun cancel(consumer: Consumer<*, *>, partitions: Collection<TopicPartition>) {
        partitions.forEach { partition -> active.remove(Assignment(consumer, partition))?.tryEmitEmpty() }
    }

    @EventListener
    fun onConsumerStopping(event: ConsumerStoppingEvent) = cancel(event.consumer, event.partitions.orEmpty())

    private class Assignment(private val consumer: Consumer<*, *>, private val partition: TopicPartition) {
        override fun equals(other: Any?): Boolean =
            other is Assignment && consumer === other.consumer && partition == other.partition

        override fun hashCode(): Int = 31 * System.identityHashCode(consumer) + partition.hashCode()
    }
}

private class KafkaPartitionRevoked(partition: TopicPartition) :
    IllegalStateException("Потребитель освободил партицию $partition до подтверждения")
