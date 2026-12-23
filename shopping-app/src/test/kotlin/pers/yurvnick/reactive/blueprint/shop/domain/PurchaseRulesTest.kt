package pers.yurvnick.reactive.blueprint.shop.domain

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Test

/** Покупка получает цену извне; для проверки правила достаточно двух предметных снимков. */
internal class PurchaseRulesTest {
    private val rules = PurchaseRules()

    @Test
    fun `стоимость рассчитывается по цене каталога и количеству`() {
        val decision = rules.decide("order-1", 3, CatalogItem("book", 1500))

        assertInstanceOf(PurchaseDecision.Confirm::class.java, decision)
        assertEquals(4500L, decision.purchase.totalMinor)
    }

    @Test
    fun `позиция с ограничением уходит на ручную проверку`() {
        val decision = rules.decide("order-2", 1, CatalogItem("camera", 40000, true))

        assertInstanceOf(PurchaseDecision.Review::class.java, decision)
    }
}
