package pers.yurvnick.reactive.blueprint.shop.adapter.cassandra.entity

import org.springframework.data.cassandra.core.mapping.PrimaryKey
import org.springframework.data.cassandra.core.mapping.Table

/** Запись о резерве конкретного заказа. Состояние `RELEASED` сохраняется для безопасного повтора снятия. */
@Table("shop_reservation")
internal data class ReservationEntity(
    @field:PrimaryKey("order_id") val orderId: String,
    val sku: String,
    val quantity: Int,
    val state: ReservationState
)

/** Состояния резерва, хранящиеся в колонке `state`. */
internal enum class ReservationState { RESERVED, RELEASED }
