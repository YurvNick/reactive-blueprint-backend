package pers.yurvnick.reactive.blueprint.shop.config

import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.dao.TransientDataAccessException
import pers.yurvnick.reactive.blueprint.core.FlowBlock
import pers.yurvnick.reactive.blueprint.core.Saga
import pers.yurvnick.reactive.blueprint.core.SagaStep
import pers.yurvnick.reactive.blueprint.core.Validation
import pers.yurvnick.reactive.blueprint.shop.application.PurchaseService
import pers.yurvnick.reactive.blueprint.shop.application.checkout.CheckoutService
import pers.yurvnick.reactive.blueprint.shop.application.checkout.CheckoutSteps
import pers.yurvnick.reactive.blueprint.shop.domain.CheckoutState
import pers.yurvnick.reactive.blueprint.shop.port.CheckoutJournal
import pers.yurvnick.reactive.blueprint.shop.port.CheckoutWallet
import pers.yurvnick.reactive.blueprint.shop.port.ProductReservations
import pers.yurvnick.reactive.blueprint.shop.validation.CheckoutOrderIdValidator
import pers.yurvnick.reactive.blueprint.shop.validation.WalletIdValidator
import pers.yurvnick.reactive.blueprint.starter.BlueprintPatterns
import pers.yurvnick.reactive.blueprint.starter.Step
import pers.yurvnick.reactive.blueprint.starter.StepRetry

/** Собирает сценарий оплаты из проверок, портов кошелька и резерва. */
@Configuration(proxyBeanMethods = false)
internal class CheckoutConfiguration {
    /** Собирает сервис оплаты. Фиксация итога в журнале завершается до формирования ответа. */
    @Bean
    fun checkoutService(
        patterns: BlueprintPatterns,
        purchases: PurchaseService,
        reservations: ProductReservations,
        wallet: CheckoutWallet,
        journal: CheckoutJournal,
        walletId: WalletIdValidator,
        orderId: CheckoutOrderIdValidator
    ): CheckoutService {
        val steps = CheckoutSteps(
            Validation(listOf(orderId, walletId)),
            purchases::find,
            journal
        )
        val saga = checkoutSaga(patterns, reservations, wallet)
        val payment = patterns.service(
            name = "checkout",
            blocks = listOf(
                Step.validate("validate-command", steps::validateCommand),
                Step.readOptional("load-purchase", call = steps::loadPurchase) { context, purchase ->
                    context.copy(purchase = purchase)
                },
                Step.calculate("prepare-payment", steps::preparePayment) { context, prepared ->
                    context.copy(payment = prepared)
                },
                Step.write("claim-payment", call = steps::claimPayment) { context, claimed ->
                    context.copy(claimed = claimed)
                },
                Step.validate("confirm-claim", steps::confirmClaim),
                Step.use(
                    "run-saga",
                    block = saga.asBlock("payment-saga"),
                    input = { context -> checkNotNull(context.payment) },
                    recover = steps::recoverSaga,
                    enrich = steps::paid
                ),
                Step.writeEffect("finish-payment", action = steps::finishPayment)
            ),
            result = Step.reply("checkout-reply", steps::reply)
        )
        return CheckoutService(payment, journal)
    }
}

/** Задаёт порядок резерва и списания. При подтверждённом отказе сага отменяет выполненные действия в обратном порядке. */
internal fun checkoutSaga(
    patterns: BlueprintPatterns,
    inventory: ProductReservations,
    wallet: CheckoutWallet
): Saga<CheckoutState> {
    val safeWalletWrite = patterns.retry(StepRetry.idempotent { it is TransientDataAccessException })
    return patterns.saga(
        "shop-checkout",
        SagaStep(
            apply = FlowBlock.effect("reserve-product", call = inventory::reserve),
            compensate = FlowBlock.effect("undo-reserve-product", call = inventory::release)
        ),
        SagaStep(
            apply = FlowBlock.effect("authorize-payment", retry = safeWalletWrite, call = wallet::authorize),
            compensate = FlowBlock.effect(
                "undo-authorize-payment",
                retry = safeWalletWrite,
                call = wallet::cancelAuthorization
            )
        ),
        SagaStep(
            apply = FlowBlock.effect("capture-payment", retry = safeWalletWrite, call = wallet::capture)
        )
    )
}
