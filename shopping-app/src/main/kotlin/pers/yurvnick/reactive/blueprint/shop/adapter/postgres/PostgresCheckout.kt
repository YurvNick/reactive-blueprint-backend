package pers.yurvnick.reactive.blueprint.shop.adapter.postgres

import org.springframework.dao.DuplicateKeyException
import org.springframework.dao.OptimisticLockingFailureException
import org.springframework.data.r2dbc.core.R2dbcEntityOperations
import org.springframework.data.relational.core.query.Criteria.where
import org.springframework.data.relational.core.query.Query.query
import org.springframework.data.relational.core.query.Update.update
import org.springframework.stereotype.Component
import pers.yurvnick.reactive.blueprint.core.SagaRejected
import pers.yurvnick.reactive.blueprint.shop.adapter.postgres.entity.CheckoutEntity
import pers.yurvnick.reactive.blueprint.shop.adapter.postgres.entity.PaymentEntity
import pers.yurvnick.reactive.blueprint.shop.adapter.postgres.entity.WalletEntity
import pers.yurvnick.reactive.blueprint.shop.domain.CheckoutState
import pers.yurvnick.reactive.blueprint.shop.domain.CheckoutStatus
import pers.yurvnick.reactive.blueprint.shop.port.CheckoutJournal
import pers.yurvnick.reactive.blueprint.shop.port.CheckoutWallet
import reactor.core.publisher.Mono

/** Ведёт журнал оплаты. Изменение остатка кошелька и запись о платеже фиксируются вместе. */
@Component
internal class PostgresCheckout(
    private val entities: R2dbcEntityOperations,
    private val transactions: PostgresTransactions
) : CheckoutWallet, CheckoutJournal {
    override fun claim(state: CheckoutState): Mono<Boolean> =
        entities.insert(CheckoutEntity(state.orderId, state.walletId, CheckoutStatus.RUNNING.name))
            .thenReturn(true).onErrorReturn(DuplicateKeyException::class.java, false)

    override fun status(orderId: String): Mono<CheckoutStatus> =
        entities.selectOne(query(where("orderId").`is`(orderId)), CheckoutEntity::class.java)
            .map { CheckoutStatus.valueOf(it.state) }

    override fun finish(orderId: String, status: CheckoutStatus): Mono<Void> {
        val running = query(where("orderId").`is`(orderId).and("state").`is`(CheckoutStatus.RUNNING.name))
        return entities.update(running, update("state", status.name), CheckoutEntity::class.java)
            .filter { it == 1L }.switchIfEmpty(Mono.error { IllegalStateException("Оплата уже завершена") }).then()
    }

    override fun authorize(state: CheckoutState): Mono<Void> {
        val payment = PaymentEntity(state.orderId, state.walletId, state.amount, "AUTHORIZED")
        val write = transactions.insertIfAbsent(entities.insert(payment)).flatMap { added ->
            if (!added) verifyPayment(state, "AUTHORIZED", "CAPTURED")
            else changeBalance(state.walletId, missing = { SagaRejected("WALLET_FUNDS_INSUFFICIENT") }) { balance ->
                if (balance < state.amount) throw SagaRejected("WALLET_FUNDS_INSUFFICIENT")
                balance - state.amount
            }
        }
        return transactions.commit(write)
    }

    override fun capture(state: CheckoutState): Mono<Void> =
        changePayment(state, "CAPTURED").flatMap { changed ->
            if (changed) Mono.empty() else verifyPayment(state, "CAPTURED")
        }

    override fun cancelAuthorization(state: CheckoutState): Mono<Void> = transactions.commit(
        changePayment(state, "VOIDED").flatMap { changed ->
            if (!changed) verifyPayment(state, "VOIDED")
            else changeBalance(
                state.walletId,
                missing = { IllegalStateException("Кошелёк не найден при отмене") }) { balance ->
                Math.addExact(balance, state.amount)
            }
        }
    )

    /** Если остаток изменился параллельно, откатывает всю операцию, чтобы её можно было повторить. */
    private fun changeBalance(walletId: String, missing: () -> RuntimeException, change: (Long) -> Long): Mono<Void> {
        val wallet = where("walletId").`is`(walletId)
        return entities.selectOne(query(wallet), WalletEntity::class.java)
            .switchIfEmpty(Mono.error(missing))
            .flatMap { current ->
                val unchanged = query(wallet.and("availableMinor").`is`(current.availableMinor))
                val balance = update("availableMinor", change(current.availableMinor))
                entities.update(unchanged, balance, WalletEntity::class.java).filter { it == 1L }
                    .switchIfEmpty(Mono.error { OptimisticLockingFailureException("Остаток кошелька изменился") })
            }.then()
    }

    private fun changePayment(state: CheckoutState, next: String): Mono<Boolean> =
        entities.update(
            query(paymentKey(state).and("state").`is`("AUTHORIZED")),
            update("state", next), PaymentEntity::class.java
        ).map { it == 1L }

    private fun verifyPayment(state: CheckoutState, vararg allowed: String): Mono<Void> =
        entities.selectOne(query(paymentKey(state)), PaymentEntity::class.java).filter { it.state in allowed }
            .switchIfEmpty(Mono.error { IllegalStateException("У платежа неожиданное состояние") }).then()

    private fun paymentKey(state: CheckoutState) = where("orderId").`is`(state.orderId)
        .and("walletId").`is`(state.walletId).and("amountMinor").`is`(state.amount)
}
