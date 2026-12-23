package pers.yurvnick.reactive.blueprint.shop.application

import pers.yurvnick.reactive.blueprint.shop.domain.PurchaseDecision
import pers.yurvnick.reactive.blueprint.shop.domain.PurchaseRules
import pers.yurvnick.reactive.blueprint.shop.dto.ConfirmedPurchase
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseContext
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseReply
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseState
import pers.yurvnick.reactive.blueprint.shop.validation.ShopValidation

/** Именованные этапы покупки, которые Spring-конфигурация соединяет в Reactor-цепочку. */
internal class PurchaseSteps(
    private val validation: ShopValidation,
    private val rules: PurchaseRules
) {
    /** Проверяет поля команды до первого обращения к источнику данных. */
    fun validateCommand(context: PurchaseContext) = validation.validateCommand(context.command)

    /** Проверяет, что каталог вернул нужный товар. */
    fun validateReference(context: PurchaseContext) {
        validation.validateCatalog(context.command.sku, context.catalogItem)
    }

    /** Рассчитывает покупку по проверенным данным и добавляет решение в контекст. */
    fun decide(context: PurchaseContext): PurchaseContext {
        val item = checkNotNull(context.catalogItem)
        val command = context.command
        return context.copy(decision = rules.decide(command.orderId, command.quantity, item))
    }

    /** Определяет, можно ли сразу сохранить покупку. */
    fun shouldStore(context: PurchaseContext): Boolean = context.decision is PurchaseDecision.Confirm

    /** Готовит подтверждённую покупку и ключ inbox для атомарного блока outbox. */
    fun confirmed(context: PurchaseContext): ConfirmedPurchase {
        val decision = checkNotNull(context.decision as? PurchaseDecision.Confirm) {
            "В транзакцию можно передать только подтверждённую покупку"
        }
        return ConfirmedPurchase(decision.purchase, context.inboxId)
    }

    /** Возвращает результат записи либо сообщает, что покупку должен проверить оператор. */
    fun reply(context: PurchaseContext): PurchaseReply = when (val decision = checkNotNull(context.decision)) {
        is PurchaseDecision.Confirm -> {
            val write = checkNotNull(context.write)
            PurchaseReply(write.purchase.orderId, PurchaseState.CONFIRMED, write.purchase.totalMinor, write.applied)
        }

        is PurchaseDecision.Review ->
            PurchaseReply(decision.purchase.orderId, PurchaseState.REVIEW_REQUIRED, decision.purchase.totalMinor)
    }
}
