package pers.yurvnick.reactive.blueprint.shop.application.checkout

import pers.yurvnick.reactive.blueprint.core.FailureReport
import pers.yurvnick.reactive.blueprint.core.FlowFailure
import pers.yurvnick.reactive.blueprint.core.InvalidCommand
import pers.yurvnick.reactive.blueprint.core.StateConflict
import pers.yurvnick.reactive.blueprint.core.Validation
import pers.yurvnick.reactive.blueprint.shop.domain.CheckoutState
import pers.yurvnick.reactive.blueprint.shop.domain.CheckoutStatus
import pers.yurvnick.reactive.blueprint.shop.domain.Purchase
import pers.yurvnick.reactive.blueprint.shop.dto.CheckoutCommand
import pers.yurvnick.reactive.blueprint.shop.dto.CheckoutContext
import pers.yurvnick.reactive.blueprint.shop.dto.CheckoutReply
import pers.yurvnick.reactive.blueprint.shop.port.CheckoutJournal
import org.slf4j.LoggerFactory
import reactor.core.publisher.Mono

/** Этапы оплаты. Чтение и запись делегируются портам, проверка и сборка результата остаются обычными функциями. */
internal class CheckoutSteps(
    private val validation: Validation<CheckoutCommand>,
    private val load: (String) -> Mono<Purchase>,
    private val journal: CheckoutJournal
) {
    /** Проверяет команду перед чтением покупки. */
    fun validateCommand(context: CheckoutContext) = validation.requireValid(context.command)

    /** Читает сохранённую покупку. Пустой результат обработает шаг подготовки оплаты. */
    fun loadPurchase(context: CheckoutContext): Mono<Purchase> = load(context.command.orderId)

    /** Проверяет покупку и вычисляет данные для резерва и списания. */
    fun preparePayment(context: CheckoutContext): CheckoutState = prepareCheckout(context.command, context.purchase)

    /** Пробует зарегистрировать попытку оплаты в журнале. */
    fun claimPayment(context: CheckoutContext): Mono<Boolean> = journal.claim(checkNotNull(context.payment))

    /** Останавливает обработку, если другой запрос уже зарегистрировал оплату. */
    fun confirmClaim(context: CheckoutContext) = requireClaim(checkNotNull(context.claimed))

    /** Запоминает успешный итог саги для последующей записи в журнал. */
    fun paid(context: CheckoutContext, payment: CheckoutState): CheckoutContext =
        context.copy(payment = payment, outcome = CheckoutStatus.PAID)

    /** Переводит предусмотренный исход саги в состояние оплаты и сохраняет диагностику. */
    fun recoverSaga(context: CheckoutContext, failure: FlowFailure): CheckoutContext {
        val outcome = when (failure.frames.lastOrNull { it.component == "saga" }?.code) {
            "COMPENSATED" -> CheckoutStatus.COMPENSATED
            "COMPENSATION_INCOMPLETE", "RECONCILIATION_REQUIRED" -> CheckoutStatus.RECONCILIATION_REQUIRED
            else -> throw failure
        }
        if (outcome == CheckoutStatus.RECONCILIATION_REQUIRED) {
            logger.error("Оплата заказа {} требует сверки", context.command.orderId, failure)
        }
        return context.copy(outcome = outcome, failure = FailureReport.from(failure))
    }

    /** Сохраняет итог оплаты перед формированием ответа. */
    fun finishPayment(context: CheckoutContext): Mono<Void> =
        journal.finish(context.command.orderId, checkNotNull(context.outcome))

    /** Формирует финальный ответ из уже сохранённого результата. */
    fun reply(context: CheckoutContext): CheckoutReply =
        CheckoutReply(context.command.orderId, checkNotNull(context.outcome), context.failure)

    companion object {
        private val logger = LoggerFactory.getLogger(CheckoutSteps::class.java)
        private val skuFormat = Regex("[a-zA-Z0-9._-]{1,128}")

        /** Проверяет загруженную покупку и подготавливает данные для резерва и списания. */
        fun prepareCheckout(command: CheckoutCommand, purchase: Purchase?): CheckoutState {
            val found = requirePurchase(purchase)
            verifyOrderId(command.orderId, found.orderId)
            verifySku(found.sku)
            verifyQuantity(found.quantity)
            verifyAmount(found.totalMinor)
            return CheckoutState(found.orderId, command.walletId, found.sku, found.quantity, found.totalMinor)
        }

        /** Продолжает оплату только для запроса, который первым зарегистрировал попытку. */
        fun requireClaim(claimed: Boolean) {
            if (!claimed) throw StateConflict("CHECKOUT_ALREADY_STARTED")
        }

        private fun requirePurchase(purchase: Purchase?): Purchase =
            purchase ?: throw InvalidCommand("PURCHASE_NOT_FOUND")

        private fun verifyOrderId(expected: String, actual: String) {
            if (actual != expected) throw StateConflict("CHECKOUT_ORDER_ID_MISMATCH")
        }

        private fun verifySku(sku: String) {
            if (!skuFormat.matches(sku)) throw StateConflict("CHECKOUT_SKU_INVALID")
        }

        private fun verifyQuantity(quantity: Int) {
            if (quantity !in 1..100) throw StateConflict("CHECKOUT_QUANTITY_INVALID")
        }

        private fun verifyAmount(amount: Long) {
            if (amount < 0) throw StateConflict("CHECKOUT_AMOUNT_INVALID")
        }
    }
}
