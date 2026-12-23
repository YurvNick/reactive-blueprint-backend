package pers.yurvnick.reactive.blueprint.shop.validation

import pers.yurvnick.reactive.blueprint.core.ValidationFailure
import pers.yurvnick.reactive.blueprint.shop.domain.CatalogItem
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseCommand
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test

private val valid = PurchaseCommand("order-42", "book", 1)

class OrderIdValidatorTest {
    private val validator = OrderIdValidator()

    @Test
    fun `идентификатор пригоден для ссылки и ключа доставки`() {
        assertNull(validator.validate(valid))
        assertEquals("PURCHASE_ID_INVALID", validator.validate(valid.copy(orderId = "/bad"))?.code)
        assertEquals("orderId", validator.validate(valid.copy(orderId = ""))?.field)
    }
}

class QuantityValidatorTest {
    private val validator = QuantityValidator()

    @Test
    fun `количество включает обе границы диапазона`() {
        assertNull(validator.validate(valid.copy(quantity = 1)))
        assertNull(validator.validate(valid.copy(quantity = 100)))
        assertEquals("PURCHASE_QUANTITY_INVALID", validator.validate(valid.copy(quantity = 0))?.code)
        assertEquals("quantity", validator.validate(valid.copy(quantity = 101))?.field)
    }
}

class SkuValidatorTest {
    private val validator = SkuValidator()

    @Test
    fun `артикул проверяется независимо от наличия позиции`() {
        assertNull(validator.validate(valid.copy(sku = "not-in-the-catalog")))
        assertEquals("PURCHASE_SKU_INVALID", validator.validate(valid.copy(sku = ""))?.code)
    }
}

class CatalogItemValidatorTest {
    private val validator = CatalogItemValidator()

    @Test
    fun `позиция должна соответствовать запрошенному артикулу`() {
        assertNull(validator.validate(CatalogValidation("book", CatalogItem("book", 1500))))
        assertEquals("PRODUCT_UNKNOWN", validator.validate(CatalogValidation("book", null))?.code)
        assertEquals("PRODUCT_UNKNOWN", validator.validate(CatalogValidation("book", CatalogItem("lamp", 1500)))?.code)
    }
}

class ShopValidationTest {
    @Test
    fun `общая проверка возвращает все нарушения одной команды`() {
        val validation = ShopValidation(OrderIdValidator(), QuantityValidator(), SkuValidator(), CatalogItemValidator())
        val failure = assertThrows(ValidationFailure::class.java) {
            validation.validateCommand(PurchaseCommand("", "", 0))
        }
        assertEquals("VALIDATION_FAILED", failure.code)
        assertEquals(listOf("orderId", "quantity", "sku"), failure.violations.map { it.field })
    }
}
