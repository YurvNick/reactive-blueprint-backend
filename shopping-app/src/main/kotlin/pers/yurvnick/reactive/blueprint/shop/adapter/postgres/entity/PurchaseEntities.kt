package pers.yurvnick.reactive.blueprint.shop.adapter.postgres.entity

import org.springframework.data.annotation.Id
import org.springframework.data.relational.core.mapping.Table

@Table("shop_purchase")
internal data class PurchaseEntity(
    @Id val orderId: String,
    val sku: String,
    val quantity: Int,
    val totalMinor: Long
)

@Table("shop_inbox")
internal data class InboxEntity(@Id val eventId: String, val orderId: String)

@Table("shop_outbox")
internal data class OutboxEntity(
    val eventId: String,
    val orderId: String,
    val sent: Boolean = false,
    @Id val sequenceNo: Long? = null
)

@Table("shop_received_result")
internal data class PurchaseResultEntity(
    @Id val eventId: String,
    val orderId: String,
    val sku: String,
    val quantity: Int,
    val totalMinor: Long,
    val revision: Long = 1
)
