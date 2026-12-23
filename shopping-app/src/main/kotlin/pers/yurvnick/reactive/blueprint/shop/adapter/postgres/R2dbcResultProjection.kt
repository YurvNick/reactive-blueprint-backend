package pers.yurvnick.reactive.blueprint.shop.adapter.postgres

import org.springframework.dao.DuplicateKeyException
import org.springframework.data.r2dbc.core.R2dbcEntityOperations
import org.springframework.data.relational.core.query.Criteria.where
import org.springframework.data.relational.core.query.Query.query
import org.springframework.data.relational.core.query.Update.update
import org.springframework.stereotype.Component
import pers.yurvnick.reactive.blueprint.core.Versioned
import pers.yurvnick.reactive.blueprint.shop.adapter.postgres.entity.PurchaseResultEntity
import pers.yurvnick.reactive.blueprint.shop.domain.Purchase
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseResult
import pers.yurvnick.reactive.blueprint.shop.dto.ResultSnapshot
import reactor.core.publisher.Mono

/** Исправляет проекцию принятого Kafka-события, только если с момента чтения её версия не изменилась. */
@Component
internal class R2dbcResultProjection(private val entities: R2dbcEntityOperations) {
    fun observed(orderId: String): Mono<Versioned<ResultSnapshot>> =
        entities.selectOne(query(where("eventId").`is`(eventId(orderId))), PurchaseResultEntity::class.java)
            .map { row ->
                val result = PurchaseResult(Purchase(row.orderId, row.sku, row.quantity, row.totalMinor))
                Versioned(row.revision, ResultSnapshot(result))
            }.defaultIfEmpty(Versioned(0L, ResultSnapshot(null)))

    fun repair(orderId: String, version: Long, snapshot: ResultSnapshot): Mono<Boolean> {
        val purchase = checkNotNull(snapshot.result).purchase
        val id = eventId(orderId)
        if (version == 0L) {
            val entity = PurchaseResultEntity(id, orderId, purchase.sku, purchase.quantity, purchase.totalMinor)
            return entities.insert(entity).thenReturn(true).onErrorReturn(DuplicateKeyException::class.java, false)
        }
        val expected = query(where("eventId").`is`(id).and("revision").`is`(version))
        val corrected = update("sku", purchase.sku).set("quantity", purchase.quantity)
            .set("totalMinor", purchase.totalMinor).set("revision", Math.incrementExact(version))
        return entities.update(expected, corrected, PurchaseResultEntity::class.java).map { it == 1L }
    }

    private fun eventId(orderId: String) = "purchase-completed-$orderId"
}
