package pers.yurvnick.reactive.blueprint.shop.adapter.postgres.entity

import org.springframework.data.annotation.Id
import org.springframework.data.relational.core.mapping.Table

@Table("shop_task")
internal data class TaskEntity(
    @Id val id: String,
    val orderId: String,
    val sku: String,
    val quantity: Int,
    val state: String,
    val replyState: String? = null,
    val totalMinor: Long? = null,
    val applied: Boolean? = null,
    val failureReport: String? = null,
    val leaseUntil: Long? = null,
    val leaseToken: String? = null
)
