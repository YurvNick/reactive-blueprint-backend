package pers.yurvnick.reactive.blueprint.shop.adapter.cassandra.entity

import org.springframework.data.cassandra.core.mapping.Column
import org.springframework.data.cassandra.core.mapping.PrimaryKey
import org.springframework.data.cassandra.core.mapping.Table

/** Строка каталога. Артикул служит ключом партиции, поэтому для поиска достаточно одного ключа. */
@Table("catalog_item")
internal data class CatalogItemEntity(
    @field:PrimaryKey val sku: String,
    @field:Column("price_minor") val priceMinor: Long,
    @field:Column("requires_approval") val requiresApproval: Boolean
)
