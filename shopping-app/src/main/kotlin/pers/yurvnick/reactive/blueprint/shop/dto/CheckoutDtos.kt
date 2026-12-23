package pers.yurvnick.reactive.blueprint.shop.dto

import pers.yurvnick.reactive.blueprint.core.FailureReport
import pers.yurvnick.reactive.blueprint.shop.domain.CheckoutStatus

/** Запрос на оплату сохранённой покупки из указанного кошелька. */
internal data class CheckoutCommand(val orderId: String, val walletId: String)

/** Итог оплаты и сведения об отказе, если понадобилась компенсация или сверка. */
internal data class CheckoutReply(val orderId: String, val status: CheckoutStatus, val failure: FailureReport? = null)

internal data class CheckoutStatusReply(val orderId: String, val status: CheckoutStatus)
