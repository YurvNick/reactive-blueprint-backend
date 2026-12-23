package pers.yurvnick.reactive.blueprint.shop.adapter.postgres.entity

import org.springframework.data.annotation.Id
import org.springframework.data.relational.core.mapping.Table

@Table("shop_checkout")
internal data class CheckoutEntity(@Id val orderId: String, val walletId: String, val state: String)

@Table("shop_wallet")
internal data class WalletEntity(@Id val walletId: String, val availableMinor: Long)

@Table("shop_payment")
internal data class PaymentEntity(
    @Id val orderId: String,
    val walletId: String,
    val amountMinor: Long,
    val state: String
)
