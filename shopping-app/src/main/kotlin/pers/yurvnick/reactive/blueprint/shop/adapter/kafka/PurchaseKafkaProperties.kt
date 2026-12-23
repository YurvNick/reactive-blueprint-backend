package pers.yurvnick.reactive.blueprint.shop.adapter.kafka

import org.springframework.boot.context.properties.ConfigurationProperties

/** Задаёт размер топиков магазина и минимальное число потребителей в каждой группе. */
@ConfigurationProperties("blueprint.shop.kafka")
internal data class PurchaseKafkaProperties(
    val partitions: Int = 2,
    val inboxEnabled: Boolean = true
) {
    init {
        require(partitions > 0) { "Число партиций Kafka должно быть положительным" }
    }
}
