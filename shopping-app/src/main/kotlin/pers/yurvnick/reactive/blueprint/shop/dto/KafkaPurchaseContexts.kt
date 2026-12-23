package pers.yurvnick.reactive.blueprint.shop.dto

import pers.yurvnick.reactive.blueprint.core.Delivery
import pers.yurvnick.reactive.blueprint.core.DeliveryResult
import pers.yurvnick.reactive.blueprint.shop.domain.Purchase

/** Результат преобразования сообщения в DTO на границе Kafka. */
internal sealed interface KafkaPayload<out T : Any> {
    data class Decoded<T : Any>(val value: T) : KafkaPayload<T>
    data object Malformed : KafkaPayload<Nothing>
}

/** Входящая доставка и результат блока inbox/DLQ перед подтверждением Kafka. */
internal data class KafkaDeliveryContext<T : Any>(
    val delivery: Delivery<KafkaPayload<T>>,
    val result: DeliveryResult? = null
)

/** Данные одной команды Kafka, которые последовательно уточняют шаги inbox. */
internal data class KafkaCommandContext(
    val delivery: Delivery<KafkaPayload<PurchaseCommand>>,
    val inboxId: String?,
    val command: PurchaseCommand? = null,
    val existing: Purchase? = null,
    val reply: PurchaseReply? = null
)

/** Входящее событие и исход записи проекции. */
internal data class KafkaResultContext(
    val delivery: Delivery<KafkaPayload<PurchaseResult>>,
    val result: PurchaseResult? = null,
    val applied: Boolean? = null
)

/** Лимит одной выгрузки outbox и идентификатор события после его отправки. */
internal data class OutboxDrainContext(val limit: Int, val eventId: String? = null)
