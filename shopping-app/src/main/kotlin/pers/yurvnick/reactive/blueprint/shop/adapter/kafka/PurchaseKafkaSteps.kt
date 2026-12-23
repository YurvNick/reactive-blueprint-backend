package pers.yurvnick.reactive.blueprint.shop.adapter.kafka

import pers.yurvnick.reactive.blueprint.core.InvalidCommand
import pers.yurvnick.reactive.blueprint.core.StateConflict
import pers.yurvnick.reactive.blueprint.shop.application.PurchaseService
import pers.yurvnick.reactive.blueprint.shop.domain.Purchase
import pers.yurvnick.reactive.blueprint.shop.dto.KafkaCommandContext
import pers.yurvnick.reactive.blueprint.shop.dto.KafkaPayload
import pers.yurvnick.reactive.blueprint.shop.dto.KafkaResultContext
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseReply
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseState
import pers.yurvnick.reactive.blueprint.shop.port.PurchaseStore
import org.springframework.stereotype.Component
import reactor.core.publisher.Mono

/** Шаги обработки событий Kafka. Конфигурация задаёт порядок их вызова и повторы. */
@Component
internal class PurchaseKafkaSteps(
    private val service: PurchaseService,
    private val store: PurchaseStore
) {
    /** Проверяет ключ, который будет записан в inbox. */
    fun checkInboxKey(context: KafkaCommandContext) {
        val inboxId = context.inboxId ?: return
        if (!inboxId.matches(kafkaEventKey)) throw InvalidCommand("PURCHASE_EVENT_ID_INVALID")
    }

    /** Сохраняет в контексте команду, полученную из сообщения. */
    fun decodeCommand(context: KafkaCommandContext): KafkaCommandContext =
        context.copy(command = requireValue(context.delivery.payload))

    /** Ищет покупку, которую уже записали для этого ключа сообщения. */
    fun findExistingPurchase(context: KafkaCommandContext): Mono<Purchase> =
        store.findByInbox(checkNotNull(context.inboxId))

    /** Проверяет, что повторная доставка относится к той же покупке. */
    fun checkRepeatedCommand(context: KafkaCommandContext) {
        val existing = context.existing ?: return
        val command = checkNotNull(context.command)
        if (existing.orderId != command.orderId || existing.sku != command.sku || existing.quantity != command.quantity) {
            throw StateConflict("PURCHASE_INBOX_CONFLICT")
        }
    }

    /** Передаёт новую команду общему сервису покупки. */
    fun placePurchase(context: KafkaCommandContext): Mono<PurchaseReply> =
        service.place(checkNotNull(context.command), context.inboxId)

    /** Возвращает исход применения команды для дальнейшего подтверждения или записи в DLQ. */
    fun finishCommand(context: KafkaCommandContext): Boolean {
        if (context.existing != null) return false
        val reply = checkNotNull(context.reply)
        if (reply.state == PurchaseState.REVIEW_REQUIRED) throw InvalidCommand("PURCHASE_MANUAL_REVIEW")
        return reply.applied
    }

    /** Читает событие результата и сохраняет его в контексте. */
    fun decodeResult(context: KafkaResultContext): KafkaResultContext =
        context.copy(result = requireValue(context.delivery.payload))

    /** Сверяет ключ Kafka с идентификатором, вычисленным из покупки. */
    fun checkResultKey(context: KafkaResultContext) {
        if (checkNotNull(context.result).eventId != context.delivery.eventId) {
            throw InvalidCommand("PURCHASE_RESULT_KEY_MISMATCH")
        }
    }

    /** Сохраняет проекцию по стабильному идентификатору события. */
    fun recordResult(context: KafkaResultContext): Mono<Boolean> =
        store.recordResult(checkNotNull(context.result))

    /** Передаёт обработчику доставки исход записи результата. */
    fun finishResult(context: KafkaResultContext): Boolean = checkNotNull(context.applied)

    private fun <T : Any> requireValue(payload: KafkaPayload<T>): T = when (payload) {
        is KafkaPayload.Decoded -> payload.value
        KafkaPayload.Malformed -> throw InvalidCommand("PURCHASE_EVENT_INVALID")
    }
}
