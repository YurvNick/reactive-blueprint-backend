package pers.yurvnick.reactive.blueprint.shop.validation

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test
import pers.yurvnick.reactive.blueprint.shop.dto.BatchRequest
import pers.yurvnick.reactive.blueprint.shop.dto.CheckoutCommand
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseCommand

class WorkflowValidatorsTest {
    @Test
    fun `валидатор пакета проверяет только количество покупок`() {
        val validator = BatchSizeValidator()
        val invalidCommand = PurchaseCommand("", "", 0)
        assertNull(validator.validate(BatchRequest(listOf(invalidCommand))))
        assertEquals("PURCHASE_BATCH_LIMIT", validator.validate(BatchRequest(emptyList()))?.code)
        assertEquals("PURCHASE_BATCH_LIMIT", validator.validate(BatchRequest(List(51) { invalidCommand }))?.code)
    }

    @Test
    fun `валидатор кошелька проверяет только форму значения`() {
        val validator = WalletIdValidator()
        assertNull(validator.validate(CheckoutCommand("", "wallet-42")))
        assertEquals("WALLET_ID_INVALID", validator.validate(CheckoutCommand("order-1", " "))?.code)
    }

    @Test
    fun `валидатор номера покупки проверяет идентификатор независимо от кошелька`() {
        val validator = CheckoutOrderIdValidator()
        assertNull(validator.validate(CheckoutCommand("order.42-test", "")))
        assertEquals("PURCHASE_ID_INVALID", validator.validate(CheckoutCommand("покупка", "wallet-42"))?.code)
    }
}
