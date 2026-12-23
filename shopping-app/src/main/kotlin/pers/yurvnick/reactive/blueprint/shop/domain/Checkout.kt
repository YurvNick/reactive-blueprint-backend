package pers.yurvnick.reactive.blueprint.shop.domain

/** Данные, необходимые для резерва и оплаты после проверки команды и покупки. */
internal data class CheckoutState(
    val orderId: String,
    val walletId: String,
    val sku: String,
    val quantity: Int,
    val amount: Long
)

internal enum class CheckoutStatus { RUNNING, PAID, COMPENSATED, RECONCILIATION_REQUIRED }
