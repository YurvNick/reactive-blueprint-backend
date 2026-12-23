package pers.yurvnick.reactive.blueprint.shop.dto

import pers.yurvnick.reactive.blueprint.shop.domain.CatalogItem
import pers.yurvnick.reactive.blueprint.shop.domain.PurchaseDecision

/** Собирает данные покупки по мере прохождения шагов. Каждый результат добавляется в новую копию. */
internal data class PurchaseContext(
    val command: PurchaseCommand,
    val inboxId: String?,
    val catalogItem: CatalogItem? = null,
    val decision: PurchaseDecision? = null,
    val write: PurchaseWrite? = null
)
