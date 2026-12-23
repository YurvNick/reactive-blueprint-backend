package pers.yurvnick.reactive.blueprint.shop.adapter.kafka

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.kafka.clients.consumer.Consumer
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.errors.SerializationException
import org.apache.kafka.common.serialization.Deserializer
import org.apache.kafka.common.serialization.StringDeserializer
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.ObjectProvider
import org.springframework.boot.autoconfigure.kafka.KafkaProperties
import org.springframework.boot.ssl.SslBundles
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory
import org.springframework.kafka.core.DefaultKafkaConsumerFactory
import org.springframework.kafka.listener.ConsumerAwareRebalanceListener
import org.springframework.kafka.listener.ContainerProperties
import org.springframework.kafka.support.serializer.JsonDeserializer
import pers.yurvnick.reactive.blueprint.shop.dto.KafkaPayload
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseCommand
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseResult
import java.util.function.Supplier

/** Фиксирует формат каждого топика и порядок асинхронного подтверждения сообщений. */
@Configuration(proxyBeanMethods = false)
internal class KafkaListenerConfiguration(
    private val properties: KafkaProperties,
    private val purchaseKafka: PurchaseKafkaProperties,
    private val sslBundles: ObjectProvider<SslBundles>,
    private val mapper: ObjectMapper,
    private val activeDeliveries: KafkaInFlightDeliveries
) {
    @Bean
    fun purchaseCommandListenerFactory(): ConcurrentKafkaListenerContainerFactory<String, KafkaPayload<PurchaseCommand>> =
        listenerFactory(PurchaseCommand::class.java)

    @Bean
    fun purchaseResultListenerFactory(): ConcurrentKafkaListenerContainerFactory<String, KafkaPayload<PurchaseResult>> =
        listenerFactory(PurchaseResult::class.java)

    private fun <T : Any> listenerFactory(
        type: Class<T>
    ): ConcurrentKafkaListenerContainerFactory<String, KafkaPayload<T>> {
        val settings = properties.buildConsumerProperties(sslBundles.getIfAvailable()).toMutableMap()
        settings[ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG] = false
        // Spring ждёт подтверждения всех записей из poll, прежде чем передать следующие.
        // Одна запись в poll исключает параллельную обработку внутри партиции.
        settings[ConsumerConfig.MAX_POLL_RECORDS_CONFIG] = 1
        val consumerFactory = DefaultKafkaConsumerFactory(
            settings,
            Supplier(::StringDeserializer),
            Supplier { TopicValueDeserializer(type, mapper) }
        )
        return ConcurrentKafkaListenerContainerFactory<String, KafkaPayload<T>>().apply {
            setConsumerFactory(consumerFactory)
            // Каждая группа читает один топик. Выделяем потребителя на партицию,
            // чтобы пауза asyncAcks одного потребителя не задерживала другие партиции.
            setConcurrency(maxOf(purchaseKafka.partitions, properties.listener.concurrency ?: 1))
            setAutoStartup(properties.listener.isAutoStartup)
            containerProperties.ackMode = ContainerProperties.AckMode.MANUAL
            containerProperties.isAsyncAcks = true
            properties.listener.pollTimeout?.let { containerProperties.pollTimeout = it.toMillis() }
            containerProperties.consumerRebalanceListener = object : ConsumerAwareRebalanceListener {
                override fun onPartitionsAssigned(
                    consumer: Consumer<*, *>,
                    partitions: Collection<TopicPartition>
                ) {
                    if (partitions.size > 1) {
                        logger.warn(
                            "Одному потребителю назначены партиции {}. Пока они обслуживаются вместе, " +
                                    "повтор в одной партиции задерживает остальные. Проверьте SHOP_KAFKA_PARTITIONS.",
                            partitions
                        )
                    }
                }

                override fun onPartitionsRevokedBeforeCommit(
                    consumer: Consumer<*, *>,
                    partitions: Collection<TopicPartition>
                ) = activeDeliveries.cancel(consumer, partitions)

                override fun onPartitionsLost(consumer: Consumer<*, *>, partitions: Collection<TopicPartition>) =
                    activeDeliveries.cancel(consumer, partitions)
            }
        }
    }

    private companion object {
        val logger = LoggerFactory.getLogger(KafkaListenerConfiguration::class.java)
    }
}

/** Сохраняет непригодную запись для маршрута DLQ, включая Kafka tombstone. */
private class TopicValueDeserializer<T : Any>(
    type: Class<T>,
    mapper: ObjectMapper
) : Deserializer<KafkaPayload<T>> {
    private val delegate = JsonDeserializer<T>(type, mapper, false)

    override fun deserialize(topic: String, data: ByteArray?): KafkaPayload<T> = try {
        delegate.deserialize(topic, data)?.let { KafkaPayload.Decoded(it) } ?: KafkaPayload.Malformed
    } catch (_: SerializationException) {
        KafkaPayload.Malformed
    }

    override fun close() = delegate.close()
}
