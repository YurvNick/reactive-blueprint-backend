package pers.yurvnick.reactive.blueprint.shop.application

import pers.yurvnick.reactive.blueprint.core.FlowBlock
import pers.yurvnick.reactive.blueprint.shop.domain.Purchase
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseCommand
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseContext
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseReply
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseResult
import pers.yurvnick.reactive.blueprint.shop.port.PurchaseStore
import pers.yurvnick.reactive.blueprint.starter.ReactiveChain
import reactor.core.publisher.Mono

/** Один сценарий покупки для HTTP, Kafka и обработчика фоновых заданий. */
internal class PurchaseService(
    private val chain: ReactiveChain<PurchaseContext, PurchaseReply>,
    private val store: PurchaseStore
) {
    /** Оформляет покупку. Для сообщений Kafka ключ inbox служит также меткой корреляции. */
    fun place(command: PurchaseCommand, inboxId: String? = null): Mono<PurchaseReply> =
        chain.execute(PurchaseContext(command, inboxId), correlationId = inboxId)

    /** Подключает покупку как обработчик строки импорта. Запуск наследует корреляцию пакета. */
    fun <I : Any> asBlock(name: String, command: (I) -> PurchaseCommand): FlowBlock<I, PurchaseReply> =
        chain.asBlock(name).mapInput("prepare-purchase") { input ->
            PurchaseContext(command(input), inboxId = null)
        }

    /** Находит подтверждённую покупку, например перед оплатой. */
    fun find(orderId: String): Mono<Purchase> = store.find(orderId)

    /** Возвращает результат, который сохранил потребитель Kafka. */
    fun result(eventId: String): Mono<PurchaseResult> = store.result(eventId)
}
