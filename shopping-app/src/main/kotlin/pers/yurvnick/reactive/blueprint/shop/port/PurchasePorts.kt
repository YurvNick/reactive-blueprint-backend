package pers.yurvnick.reactive.blueprint.shop.port

import pers.yurvnick.reactive.blueprint.core.CodedFailure
import pers.yurvnick.reactive.blueprint.core.OutboxEvent
import pers.yurvnick.reactive.blueprint.core.PendingOutbox
import pers.yurvnick.reactive.blueprint.shop.domain.CatalogItem
import pers.yurvnick.reactive.blueprint.shop.domain.Purchase
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseResult
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseWrite
import reactor.core.publisher.Mono

/** Находит товар по артикулу для проверки покупки и расчёта её стоимости. */
fun interface PurchaseCatalog {
    /** Возвращает товар или пустой результат, если артикул неизвестен. */
    fun item(sku: String): Mono<CatalogItem>
}

/** Временный сбой каталога. Поиск по тому же артикулу можно повторить. */
class CatalogTemporarilyUnavailable(cause: Throwable) : RuntimeException("Каталог временно недоступен", cause),
    CodedFailure {
    override val code: String = "CATALOG_TEMPORARILY_UNAVAILABLE"
}

/** Хранит покупки, учитывает повторы входящих событий и готовит результаты к публикации. */
interface PurchaseStore : PendingOutbox<PurchaseResult> {
    /** Записывает покупку, её событие и ключ входящего сообщения, если он задан, в одной транзакции. */
    fun complete(
        purchase: Purchase,
        inboxId: String?,
        event: OutboxEvent<PurchaseResult> = PurchaseResult(purchase).let { OutboxEvent(it.eventId, it) }
    ): Mono<PurchaseWrite>

    /** Читает подтверждённую покупку по её идентификатору. */
    fun find(orderId: String): Mono<Purchase>

    /** Находит покупку, сохранённую при обработке входящего сообщения. */
    fun findByInbox(eventId: String): Mono<Purchase>

    /** Сохраняет полученный результат. При повторном событии возвращает `false`. */
    fun recordResult(result: PurchaseResult): Mono<Boolean>

    /** Читает сохранённый результат по идентификатору события. */
    fun result(eventId: String): Mono<PurchaseResult>
}
