package pers.yurvnick.reactive.blueprint.shop.adapter.cassandra

import pers.yurvnick.reactive.blueprint.shop.adapter.cassandra.entity.CatalogItemEntity
import pers.yurvnick.reactive.blueprint.shop.domain.CatalogItem
import pers.yurvnick.reactive.blueprint.shop.port.CatalogTemporarilyUnavailable
import pers.yurvnick.reactive.blueprint.shop.port.PurchaseCatalog
import org.springframework.dao.TransientDataAccessException
import org.springframework.data.cassandra.CassandraConnectionFailureException
import org.springframework.data.cassandra.core.ReactiveCassandraOperations
import org.springframework.data.cassandra.core.cql.QueryOptions
import org.springframework.data.cassandra.core.query.Criteria.where
import org.springframework.data.cassandra.core.query.Query.query
import org.springframework.stereotype.Component
import reactor.core.publisher.Mono

/**
 * Ищет товар в Cassandra по артикулу. Чтобы оформить покупку, цепочка заранее получает
 * цену и узнаёт, нужна ли ручная проверка.
 */
@Component
internal class CassandraPurchaseCatalog(private val cassandra: ReactiveCassandraOperations) : PurchaseCatalog {
    private val readOptions = QueryOptions.builder().idempotent(true).build()

    /** Возвращает пустой `Mono`, если товара с таким артикулом нет. При временном сбое чтение можно повторить. */
    override fun item(sku: String): Mono<CatalogItem> =
        cassandra.selectOne(query(where("sku").`is`(sku)).queryOptions(readOptions), CatalogItemEntity::class.java)
            .map { CatalogItem(it.sku, it.priceMinor, it.requiresApproval) }
            .onErrorMap(::temporary, ::CatalogTemporarilyUnavailable)

    private fun temporary(error: Throwable): Boolean =
        error is TransientDataAccessException || error is CassandraConnectionFailureException
}
