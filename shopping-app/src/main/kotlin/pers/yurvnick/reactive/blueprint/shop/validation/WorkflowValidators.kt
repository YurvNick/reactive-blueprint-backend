package pers.yurvnick.reactive.blueprint.shop.validation

import pers.yurvnick.reactive.blueprint.core.Validator
import pers.yurvnick.reactive.blueprint.core.Violation
import pers.yurvnick.reactive.blueprint.shop.dto.BatchRequest
import pers.yurvnick.reactive.blueprint.shop.dto.CheckoutCommand
import org.springframework.stereotype.Component

/** Ограничивает размер пакета до запуска обработки. */
@Component
internal class BatchSizeValidator : Validator<BatchRequest> {
    override fun validate(input: BatchRequest): Violation? =
        if (input.purchases.size in 1..50) null
        else Violation("purchases", "PURCHASE_BATCH_LIMIT", "Пакет должен содержать от 1 до 50 покупок.")
}

/** Проверяет форму идентификатора кошелька до обращения к хранилищу. */
@Component
internal class WalletIdValidator : Validator<CheckoutCommand> {
    override fun validate(input: CheckoutCommand): Violation? =
        if (checkoutIdFormat.matches(input.walletId)) null
        else Violation("walletId", "WALLET_ID_INVALID", "Укажите от 1 до 128 допустимых символов.")
}

/** Проверяет идентификатор покупки до чтения заказа и начала оплаты. */
@Component
internal class CheckoutOrderIdValidator : Validator<CheckoutCommand> {
    override fun validate(input: CheckoutCommand): Violation? =
        if (checkoutIdFormat.matches(input.orderId)) null
        else Violation("orderId", "PURCHASE_ID_INVALID", "Укажите от 1 до 128 допустимых символов.")
}

private val checkoutIdFormat = Regex("[a-zA-Z0-9._-]{1,128}")
