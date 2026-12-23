package pers.yurvnick.reactive.blueprint.shop.dto

import pers.yurvnick.reactive.blueprint.core.FailureReport
import pers.yurvnick.reactive.blueprint.shop.domain.CheckoutState
import pers.yurvnick.reactive.blueprint.shop.domain.CheckoutStatus
import pers.yurvnick.reactive.blueprint.shop.domain.Purchase

/** Состояние оплаты, которое передаётся от чтения покупки до окончательного ответа. */
internal data class CheckoutContext(
    val command: CheckoutCommand,
    val purchase: Purchase? = null,
    val payment: CheckoutState? = null,
    val claimed: Boolean? = null,
    val outcome: CheckoutStatus? = null,
    val failure: FailureReport? = null
)
