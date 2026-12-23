package pers.yurvnick.reactive.blueprint.shop.adapter.cassandra

import com.datastax.oss.driver.api.core.DefaultConsistencyLevel.SERIAL
import org.springframework.data.cassandra.core.InsertOptions
import org.springframework.data.cassandra.core.ReactiveCassandraOperations
import org.springframework.data.cassandra.core.UpdateOptions
import org.springframework.data.cassandra.core.cql.QueryOptions
import org.springframework.data.cassandra.core.query.Criteria.where
import org.springframework.data.cassandra.core.query.Query.query
import org.springframework.data.cassandra.core.query.Update.update
import org.springframework.stereotype.Component
import pers.yurvnick.reactive.blueprint.core.SagaRejected
import pers.yurvnick.reactive.blueprint.shop.adapter.cassandra.entity.ReservationEntity
import pers.yurvnick.reactive.blueprint.shop.adapter.cassandra.entity.ReservationState
import pers.yurvnick.reactive.blueprint.shop.domain.CheckoutState
import pers.yurvnick.reactive.blueprint.shop.port.ProductReservations
import reactor.core.publisher.Mono

/** Резерв привязан к заказу. Условные записи в Cassandra защищают его от повторного создания или снятия. */
@Component
internal class CassandraReservations(private val cassandra: ReactiveCassandraOperations) : ProductReservations {
    private val insertOptions = InsertOptions.builder().withIfNotExists().serialConsistencyLevel(SERIAL).build()
    private val releaseOptions = UpdateOptions.builder()
        .ifCondition(where("state").`is`(ReservationState.RESERVED.name))
        .serialConsistencyLevel(SERIAL)
        .build()

    // После отказа условной записи читаем актуальное состояние с учётом параллельных операций.
    private val readOptions = QueryOptions.builder().consistencyLevel(SERIAL).idempotent(true).build()

    /** При повторе сравнивает активный резерв с заказом. Другой состав или снятый резерв означают конфликт. */
    override fun reserve(state: CheckoutState): Mono<Void> {
        val expected = ReservationEntity(state.orderId, state.sku, state.quantity, ReservationState.RESERVED)
        return cassandra.insert(expected, insertOptions).flatMap { write ->
            if (write.wasApplied()) Mono.empty()
            else current(state.orderId).filter { it == expected }
                .switchIfEmpty(Mono.error { SagaRejected("RESERVATION_CONFLICT") }).then()
        }
    }

    /** Снимает активный резерв. Ранее снятый резерв подтверждает успешную компенсацию. */
    override fun release(state: CheckoutState): Mono<Void> =
        cassandra.update(
            query(where("orderId").`is`(state.orderId)).queryOptions(releaseOptions),
            update("state", ReservationState.RELEASED.name),
            ReservationEntity::class.java
        ).flatMap { applied ->
            if (applied) Mono.empty()
            else current(state.orderId).filter { it.state == ReservationState.RELEASED }
                .switchIfEmpty(Mono.error { IllegalStateException("Не удалось подтвердить снятие резерва") }).then()
        }

    private fun current(orderId: String): Mono<ReservationEntity> = cassandra.selectOne(
        query(where("orderId").`is`(orderId)).queryOptions(readOptions), ReservationEntity::class.java
    )
}
