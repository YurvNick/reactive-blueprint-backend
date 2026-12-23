package pers.yurvnick.reactive.blueprint.shop.domain

/** Снимок позиции каталога, который передаётся в бизнес-правило извне. */
data class CatalogItem(val sku: String, val priceMinor: Long, val requiresApproval: Boolean = false)

/** Подтверждённая покупка. Сумма указана в минимальных денежных единицах. */
data class Purchase(val orderId: String, val sku: String, val quantity: Int, val totalMinor: Long)

/** Покупка либо готова к записи, либо требует проверки оператором. */
sealed interface PurchaseDecision {
    val purchase: Purchase

    data class Confirm(override val purchase: Purchase) : PurchaseDecision
    data class Review(override val purchase: Purchase) : PurchaseDecision
}

/** Рассчитывает покупку по данным, которые уже загрузило приложение. */
class PurchaseRules {
    /** Считает сумму и определяет, можно ли подтвердить покупку сразу. */
    fun decide(orderId: String, quantity: Int, item: CatalogItem): PurchaseDecision {
        val total = Math.multiplyExact(item.priceMinor, quantity.toLong())
        val purchase = Purchase(orderId, item.sku, quantity, total)
        return if (item.requiresApproval) PurchaseDecision.Review(purchase) else PurchaseDecision.Confirm(purchase)
    }
}
