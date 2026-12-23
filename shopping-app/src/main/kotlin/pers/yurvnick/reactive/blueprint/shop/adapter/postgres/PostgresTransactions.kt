package pers.yurvnick.reactive.blueprint.shop.adapter.postgres

import org.springframework.dao.DuplicateKeyException
import org.springframework.stereotype.Component
import org.springframework.transaction.ReactiveTransactionManager
import org.springframework.transaction.TransactionDefinition
import org.springframework.transaction.reactive.TransactionalOperator
import org.springframework.transaction.support.DefaultTransactionDefinition
import reactor.core.publisher.Mono

/** Общий порядок коммита и обработки конфликтов уникальности для PostgreSQL. */
@Component
internal class PostgresTransactions(manager: ReactiveTransactionManager) {
    private val transaction = TransactionalOperator.create(manager)
    private val savepoint = TransactionalOperator.create(
        manager,
        DefaultTransactionDefinition(TransactionDefinition.PROPAGATION_NESTED)
    )

    /** Передаёт результат подписчику после фиксации всей операции. */
    fun <T> commit(action: Mono<T>): Mono<T> = transaction.transactional(action)

    /**
     * Вставляет запись под уникальным ключом. При конфликте откатывает вставку до точки
     * сохранения, чтобы внешняя транзакция могла прочитать ранее записанное значение.
     */
    fun <T> insertIfAbsent(insert: Mono<T>): Mono<Boolean> = savepoint.transactional(insert)
        .thenReturn(true)
        .onErrorReturn(DuplicateKeyException::class.java, false)
}
