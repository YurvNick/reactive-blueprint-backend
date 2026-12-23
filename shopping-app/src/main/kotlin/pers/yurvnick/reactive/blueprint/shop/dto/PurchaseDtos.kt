package pers.yurvnick.reactive.blueprint.shop.dto

import pers.yurvnick.reactive.blueprint.core.Outcome
import pers.yurvnick.reactive.blueprint.core.RepairResult
import pers.yurvnick.reactive.blueprint.shop.domain.Purchase
import com.fasterxml.jackson.annotation.JsonProperty

/** Запрос на покупку. Цену магазин берёт из каталога. */
data class PurchaseCommand(val orderId: String, val sku: String, val quantity: Int)

enum class PurchaseState { CONFIRMED, REVIEW_REQUIRED }

/** Итог обработки. Поле [applied] показывает, была ли покупка создана при этом вызове. */
data class PurchaseReply(
    val orderId: String,
    val state: PurchaseState,
    val totalMinor: Long,
    val applied: Boolean = false
)

/** Событие о подтверждении покупки. Повторные публикации используют тот же ключ. */
data class PurchaseResult(val purchase: Purchase) {
    @get:JsonProperty(access = JsonProperty.Access.READ_ONLY)
    val eventId: String get() = "purchase-completed-${purchase.orderId}"
}

/** Результат атомарной записи покупки и события. */
data class PurchaseWrite(val purchase: Purchase, val applied: Boolean)

internal data class ConfirmedPurchase(val purchase: Purchase, val inboxId: String?)
internal data class BatchRequest(val purchases: List<PurchaseCommand>)
internal data class BatchReply(val accepted: Int, val review: Int, val rejected: List<Outcome.Rejected>)
internal data class ReconcileRequest(val orderId: String, val dryRun: Boolean = true)
internal data class ReconcileReply(val outcome: RepairResult)

/** Снимок для сверки. `null` показывает, что запись результата нужно восстановить. */
internal data class ResultSnapshot(val result: PurchaseResult?)

/** Задание, на которое обработчик получил аренду с отдельным токеном. */
data class ClaimedPurchase(val id: String, val command: PurchaseCommand, val token: String)
