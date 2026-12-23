package pers.yurvnick.reactive.blueprint.shop.application

import pers.yurvnick.reactive.blueprint.core.Outcome
import pers.yurvnick.reactive.blueprint.core.Validation
import pers.yurvnick.reactive.blueprint.shop.dto.BatchReply
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseBatchContext
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseReply
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseState
import pers.yurvnick.reactive.blueprint.shop.validation.BatchSizeValidator

/** Шаги пакетного импорта покупок и его итоговый отчёт. */
internal class PurchaseBatchSteps(validator: BatchSizeValidator) {
    private val validation = Validation(listOf(validator))

    /** Проверяет размер пакета до запуска поэлементной обработки. */
    fun validate(context: PurchaseBatchContext) = validation.requireValid(context.request)

    /** Разделяет подтверждённые покупки, ручную проверку и отклонённые строки. */
    fun reply(context: PurchaseBatchContext): BatchReply {
        val passed = context.outcomes.filterIsInstance<Outcome.Accepted<PurchaseReply>>()
        val confirmed = passed.count { it.value.state == PurchaseState.CONFIRMED }
        return BatchReply(confirmed, passed.size - confirmed, context.outcomes.filterIsInstance<Outcome.Rejected>())
    }
}
