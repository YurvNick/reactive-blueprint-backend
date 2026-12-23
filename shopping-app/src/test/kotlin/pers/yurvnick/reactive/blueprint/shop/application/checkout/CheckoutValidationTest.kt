package pers.yurvnick.reactive.blueprint.shop.application.checkout

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test
import pers.yurvnick.reactive.blueprint.core.InvalidCommand
import pers.yurvnick.reactive.blueprint.core.StateConflict
import pers.yurvnick.reactive.blueprint.shop.domain.CheckoutState
import pers.yurvnick.reactive.blueprint.shop.domain.Purchase
import pers.yurvnick.reactive.blueprint.shop.dto.CheckoutCommand

internal class CheckoutValidationTest {
    private val command = CheckoutCommand("order-1", "wallet-1")
    private val purchase = Purchase("order-1", "book", 1, 1500)

    @Test
    fun `собирает состояние оплаты из проверенной покупки`() {
        val free = purchase.copy(totalMinor = 0)

        assertEquals(CheckoutState("order-1", "wallet-1", "book", 1, 0), CheckoutSteps.prepareCheckout(command, free))
    }

    @Test
    fun `отклоняет отсутствие покупки и каждое нарушение в данных перед оплатой`() {
        val invalidPurchases = listOf(
            null to "PURCHASE_NOT_FOUND",
            purchase.copy(orderId = "other-order") to "CHECKOUT_ORDER_ID_MISMATCH",
            purchase.copy(sku = " ") to "CHECKOUT_SKU_INVALID",
            purchase.copy(quantity = 101) to "CHECKOUT_QUANTITY_INVALID",
            purchase.copy(totalMinor = -1) to "CHECKOUT_AMOUNT_INVALID"
        )

        for ((invalidPurchase, code) in invalidPurchases) {
            val error = assertThrows(InvalidCommand::class.java) {
                CheckoutSteps.prepareCheckout(command, invalidPurchase)
            }
            assertEquals(code, error.code)
        }
    }

    @Test
    fun `вторая попытка оплаты той же покупки отклоняется`() {
        val error = assertThrows(StateConflict::class.java) { CheckoutSteps.requireClaim(claimed = false) }
        assertEquals("CHECKOUT_ALREADY_STARTED", error.code)
    }
}
