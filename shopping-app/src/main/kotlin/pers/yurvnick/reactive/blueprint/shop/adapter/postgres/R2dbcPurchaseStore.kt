package pers.yurvnick.reactive.blueprint.shop.adapter.postgres

import org.springframework.dao.DuplicateKeyException
import org.springframework.data.domain.Sort
import org.springframework.data.r2dbc.core.R2dbcEntityOperations
import org.springframework.data.relational.core.query.Criteria.where
import org.springframework.data.relational.core.query.Query.query
import org.springframework.data.relational.core.query.Update.update
import org.springframework.stereotype.Component
import pers.yurvnick.reactive.blueprint.core.OutboxEvent
import pers.yurvnick.reactive.blueprint.core.StateConflict
import pers.yurvnick.reactive.blueprint.shop.adapter.postgres.entity.InboxEntity
import pers.yurvnick.reactive.blueprint.shop.adapter.postgres.entity.OutboxEntity
import pers.yurvnick.reactive.blueprint.shop.adapter.postgres.entity.PurchaseEntity
import pers.yurvnick.reactive.blueprint.shop.adapter.postgres.entity.PurchaseResultEntity
import pers.yurvnick.reactive.blueprint.shop.domain.Purchase
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseResult
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseWrite
import pers.yurvnick.reactive.blueprint.shop.port.PurchaseStore
import reactor.core.publisher.Flux
import reactor.core.publisher.Mono

/** Покупка, отметка inbox и событие outbox фиксируются в одной транзакции PostgreSQL. */
@Component
internal class R2dbcPurchaseStore(
    private val entities: R2dbcEntityOperations,
    private val transactions: PostgresTransactions
) : PurchaseStore {
    override fun complete(
        purchase: Purchase,
        inboxId: String?,
        event: OutboxEvent<PurchaseResult>
    ): Mono<PurchaseWrite> {
        require(event.id == event.payload.eventId && event.payload.purchase == purchase) {
            "Событие outbox должно совпадать с покупкой и использовать её постоянный идентификатор"
        }
        val write = if (inboxId == null) savePurchase(purchase, event.id) else {
            transactions.insertIfAbsent(entities.insert(InboxEntity(inboxId, purchase.orderId)))
                .flatMap { inserted ->
                    if (inserted) savePurchase(purchase, event.id)
                    else replayInbox(inboxId, purchase)
                }
        }
        return transactions.commit(write)
    }

    override fun find(orderId: String): Mono<Purchase> =
        entities.selectOne(query(where("orderId").`is`(orderId)), PurchaseEntity::class.java)
            .map { Purchase(it.orderId, it.sku, it.quantity, it.totalMinor) }

    override fun findByInbox(eventId: String): Mono<Purchase> = inbox(eventId).flatMap { find(it.orderId) }

    /** Читает пачку событий и одним запросом загружает связанные покупки. Порядок задаёт номер в outbox. */
    override fun pending(limit: Int): Flux<OutboxEvent<PurchaseResult>> =
        entities.select(
            query(where("sent").`is`(false)).sort(Sort.by("sequenceNo")).limit(limit),
            OutboxEntity::class.java
        ).collectList().flatMapMany { batch ->
            if (batch.isEmpty()) Flux.empty()
            else {
                val ids = batch.map(OutboxEntity::orderId).distinct()
                entities.select(query(where("orderId").`in`(ids)), PurchaseEntity::class.java)
                    .collectMap(PurchaseEntity::orderId).flatMapMany { orders ->
                        Flux.fromIterable(batch).map { event ->
                            val order = orders.getValue(event.orderId)
                            val purchase = Purchase(order.orderId, order.sku, order.quantity, order.totalMinor)
                            OutboxEvent(event.eventId, PurchaseResult(purchase))
                        }
                    }
            }
        }

    override fun markSent(id: String): Mono<Void> =
        entities.update(query(where("eventId").`is`(id)), update("sent", true), OutboxEntity::class.java).then()

    override fun recordResult(result: PurchaseResult): Mono<Boolean> {
        val purchase = result.purchase
        return entities.insert(
            PurchaseResultEntity(
                result.eventId, purchase.orderId, purchase.sku,
                purchase.quantity, purchase.totalMinor
            )
        ).thenReturn(true)
            .onErrorResume(DuplicateKeyException::class.java) {
                this.result(result.eventId).map { existing ->
                    if (existing != result) throw StateConflict("PURCHASE_RESULT_CONFLICT")
                    false
                }
            }
    }

    override fun result(eventId: String): Mono<PurchaseResult> =
        entities.selectOne(query(where("eventId").`is`(eventId)), PurchaseResultEntity::class.java)
            .map { PurchaseResult(Purchase(it.orderId, it.sku, it.quantity, it.totalMinor)) }

    private fun savePurchase(purchase: Purchase, eventId: String): Mono<PurchaseWrite> {
        val entity = PurchaseEntity(purchase.orderId, purchase.sku, purchase.quantity, purchase.totalMinor)
        return transactions.insertIfAbsent(entities.insert(entity)).flatMap { inserted ->
            if (!inserted) samePurchase(purchase)
            else entities.insert(OutboxEntity(eventId, purchase.orderId))
                .thenReturn(PurchaseWrite(purchase, applied = true))
        }
    }

    private fun replayInbox(eventId: String, purchase: Purchase): Mono<PurchaseWrite> =
        inbox(eventId).flatMap { saved ->
            if (saved.orderId != purchase.orderId) Mono.error(StateConflict("PURCHASE_CONFLICT"))
            else samePurchase(purchase)
        }

    private fun samePurchase(purchase: Purchase): Mono<PurchaseWrite> =
        find(purchase.orderId).switchIfEmpty(Mono.error { IllegalStateException("Для записи inbox не найдена покупка") })
            .map { saved ->
                if (saved != purchase) throw StateConflict("PURCHASE_CONFLICT")
                PurchaseWrite(saved, applied = false)
            }

    private fun inbox(eventId: String): Mono<InboxEntity> =
        entities.selectOne(query(where("eventId").`is`(eventId)), InboxEntity::class.java)
}
