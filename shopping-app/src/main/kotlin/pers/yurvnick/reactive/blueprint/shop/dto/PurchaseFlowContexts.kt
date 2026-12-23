package pers.yurvnick.reactive.blueprint.shop.dto

import pers.yurvnick.reactive.blueprint.core.Outcome
import pers.yurvnick.reactive.blueprint.core.TaskStatus

/** Статус, который дополняется во время ожидания и повторного чтения. */
internal data class TaskWaitContext(
    val id: String,
    val status: TaskStatus<PurchaseReply>? = null,
    val timedOut: Boolean = false
)

/** Запрос на пакетную обработку и накопленный отчёт. */
internal data class PurchaseBatchContext(
    val request: BatchRequest,
    val outcomes: List<Outcome<PurchaseReply>> = emptyList()
)

/** Задание, на которое получена аренда, и состояние для записи после обработки. */
internal data class PurchaseJobContext(
    val claim: ClaimedPurchase? = null,
    val status: TaskStatus<PurchaseReply>? = null
)
