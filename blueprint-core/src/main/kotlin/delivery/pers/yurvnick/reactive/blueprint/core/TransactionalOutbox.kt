package pers.yurvnick.reactive.blueprint.core

import reactor.core.publisher.Flux
import reactor.core.publisher.Mono
import java.util.concurrent.atomic.AtomicBoolean

/**
 * Событие, которое приложение сохраняет вместе с изменениями и публикует отдельным процессом.
 *
 * @property id Идентификатор события, одинаковый при повторных отправках.
 * @property payload Данные события.
 */
data class OutboxEvent<E>(val id: String, val payload: E)

/** Сохраняет изменение и событие outbox одной транзакцией. Это позволяет отправить событие даже после перезапуска. */
fun interface AtomicOutboxWrite<C, E> {
    /** Записывает изменение и событие в одной локальной транзакции. */
    fun commit(command: C, event: OutboxEvent<E>): Mono<Void>
}

/**
 * Позволяет зафиксировать изменение и событие в одной транзакции. Используйте, когда после
 * записи данных приложение должно надёжно отправить событие в другой сервис.
 *
 * Например, заказ и событие о его создании можно сохранить так:
 * ```kotlin
 * val outbox = TransactionalOutbox(store, { order: Order ->
 *     OutboxEvent("created-${order.id}", order)
 * }, steps)
 * outbox.append(order)
 * ```
 *
 * [AtomicOutboxWrite] сохраняет заказ и событие. [append] и [asBlock] возвращают событие после
 * фиксации транзакции. Брокеру его отдельно отправляет [OutboxRelay].
 *
 * @param commitRetry Подходит порту, который безопасно повторяет транзакцию с тем же ключом команды
 *     и идентификатором события.
 */
class TransactionalOutbox<C, E>(
    store: AtomicOutboxWrite<C, E>,
    eventFor: (C) -> OutboxEvent<E>,
    private val steps: StepExecutor,
    commitRetry: RetryPolicy? = null
) {
    private val buildEvent = outboxEventBlock(eventFor)
    private val commit = FlowBlock.effect<OutboxWrite<C, E>>("commit-domain-and-event", commitRetry) {
        store.commit(it.command, it.event)
    }
    private val reply = FlowBlock.sync<OutboxWrite<C, E>, OutboxEvent<E>>("outbox-event", OutboxWrite<C, E>::event)

    /**
     * Формирует событие и отдаёт его вызывающему после фиксации транзакции.
     * Отправкой брокеру занимается [OutboxRelay].
     */
    fun append(command: C): Mono<OutboxEvent<E>> = append(command, steps)

    /**
     * Встраивает транзакционную запись в цепочку. [command] извлекает команду из её входа,
     * а следующий блок получает событие после фиксации изменений.
     */
    fun <I : Any> asBlock(name: String, command: (I) -> C): FlowBlock<I, OutboxEvent<E>> =
        FlowBlock.composed(name) { _, input -> this@TransactionalOutbox.append(command(input), this) }

    private fun append(command: C, executor: StepExecutor): Mono<OutboxEvent<E>> = executor.flow(OUTBOX_WRITE) {
        val prepared = executor.execute(OUTBOX_WRITE, buildEvent, OutboxCommand(command))
        val saved = executor.append(OUTBOX_WRITE, prepared, commit)
        executor.append(OUTBOX_WRITE, saved, reply)
    }
}

/** Встраивает outbox в цепочку, когда её вход уже является командой записи. */
fun <C : Any, E> TransactionalOutbox<C, E>.asBlock(name: String): FlowBlock<C, OutboxEvent<E>> =
    asBlock(name) { it }

/**
 * Сохраняет изменение и событие одной транзакцией и возвращает результат записи.
 *
 * Например, API покупки может сразу сообщить сумму и указать, создался заказ сейчас или пришёл
 * повтор команды. Реализация порта одновременно сохраняет покупку, ключ входящего события и запись outbox.
 * [asBlock] позволяет встроить транзакцию в цепочку вместе с другими блоками.
 * [OutboxRelay] публикует событие позже, независимо от ответа API.
 *
 * @param commit Вызов хранилища. Возвращает один результат после фиксации всех записей.
 * @param eventFor Формирует из команды событие с постоянным идентификатором.
 * @param steps Записывает построение события и запись под общим идентификатором запроса.
 * @param commitRetry Подходит, если порт безопасно принимает повтор с тем же идентификатором.
 */
class TransactionalOutboxResult<C, E, R : Any>(
    commit: (C, OutboxEvent<E>) -> Mono<R>,
    eventFor: (C) -> OutboxEvent<E>,
    private val steps: StepExecutor,
    commitRetry: RetryPolicy? = null
) {
    private val buildEvent = outboxEventBlock(eventFor)
    private val commitWithResult = FlowBlock.write<OutboxWrite<C, E>, R>("commit-domain-and-event", commitRetry) {
        commit(it.command, it.event).switchIfEmpty(Mono.error {
            IllegalStateException("Запись outbox не вернула квитанцию")
        })
    }

    /**
     * Формирует событие один раз при подписке и передаёт его же при повторах транзакции.
     * Если порт завершится без результата, цепочка вернёт ошибку.
     */
    fun append(command: C): Mono<R> = append(command, steps)

    /**
     * Встраивает транзакционную запись с квитанцией в другую цепочку.
     * [command] извлекает команду из входа блока. Следующая операция получает квитанцию после фиксации.
     */
    fun <I : Any> asBlock(name: String, command: (I) -> C): FlowBlock<I, R> =
        FlowBlock.composed(name) { _, input -> this@TransactionalOutboxResult.append(command(input), this) }

    private fun append(command: C, executor: StepExecutor): Mono<R> = executor.flow(OUTBOX_WRITE) {
        val prepared = executor.execute(OUTBOX_WRITE, buildEvent, OutboxCommand(command))
        executor.append(OUTBOX_WRITE, prepared, commitWithResult)
    }
}

/** Встраивает outbox с квитанцией в цепочку, если её вход уже является командой записи. */
fun <C : Any, E, R : Any> TransactionalOutboxResult<C, E, R>.asBlock(name: String): FlowBlock<C, R> =
    asBlock(name) { it }

/** Порт хранилища outbox. Читает ожидающие отправки записи и сохраняет отметку после подтверждения брокера. */
interface PendingOutbox<E> {
    /**
     * Возвращает до [limit] ожидающих отправки записей. Распределение записей между экземплярами
     * приложения обеспечивает хранилище.
     */
    fun pending(limit: Int): Flux<OutboxEvent<E>>

    /** Отмечает событие [id] как отправленное. Завершается после фиксации отметки. */
    fun markSent(id: String): Mono<Void>
}

/**
 * Публикует сохранённые события по очереди и отмечает каждое после подтверждения брокера.
 *
 * Например, обработчик вызывает `relay.drain(100)` и получает идентификатор каждого события
 * после отметки об отправке. Порт публикации возвращает `Mono<Void>`, который завершается
 * после подтверждения брокера. Сбой между подтверждением и записью отметки может привести к
 * дублирующей публикации. Получатель может распознать её по [OutboxEvent.id].
 * Для нескольких обработчиков разделите записи между ними или передавайте права на обработку через хранилище.
 *
 * @param publishRetry Подходит, если повтор отправки с тем же ключом идемпотентен.
 * @param markSentRetry Подходит, если повтор записи отметки безопасен. В пределах подписки
 *     повтор отметки не отправляет событие заново.
 */
class OutboxRelay<E>(
    store: PendingOutbox<E>,
    publish: (OutboxEvent<E>) -> Mono<Void>,
    private val steps: StepExecutor,
    publishRetry: RetryPolicy? = null,
    markSentRetry: RetryPolicy? = null
) {
    private val draining = AtomicBoolean()
    private val pending = FlowBlock.stream("read-pending", store::pending)
    private val publishEvent = FlowBlock.effect("publish", publishRetry, publish)
    private val markSent = FlowBlock.effect<OutboxEvent<E>>("mark-sent", markSentRetry) { store.markSent(it.id) }
    private val reply = FlowBlock.sync<OutboxEvent<E>, String>("published-event-id", OutboxEvent<E>::id)

    /** Обрабатывает одну активную подписку на экземпляр. Между экземплярами записи распределяет хранилище. */
    fun drain(limit: Int): Flux<String> = drain(limit, steps)

    /**
     * Встраивает relay как потоковый блок. На входе получает предел выборки, на выходе даёт
     * идентификаторы событий после отметки об отправке. Ограничение на одну активную подписку
     * действует и при прямом запуске, и при запуске блока в составе цепочки.
     */
    fun asBlock(name: String): FlowBlock<Int, String> =
        FlowBlock.composedStream(name) { _, limit -> this@OutboxRelay.drain(limit, this) }

    private fun drain(limit: Int, executor: StepExecutor): Flux<String> {
        require(limit > 0)
        return Flux.using(
            {
                check(draining.compareAndSet(false, true)) { "Этот экземпляр outbox уже отправляет события" }
                Unit
            },
            {
                executor.executeStream(OUTBOX_RELAY, pending, limit).take(limit.toLong()).concatMap { event ->
                    val published = executor.execute(OUTBOX_RELAY, publishEvent, event)
                    val marked = executor.append(OUTBOX_RELAY, published, markSent)
                    executor.append(OUTBOX_RELAY, marked, reply)
                }
            },
            { draining.set(false) }
        )
    }
}

private const val OUTBOX_WRITE = "outbox-write"
private const val OUTBOX_RELAY = "outbox-relay"

private data class OutboxCommand<C>(val value: C)
private data class OutboxWrite<C, E>(val command: C, val event: OutboxEvent<E>)

private fun <C, E> outboxEventBlock(eventFor: (C) -> OutboxEvent<E>): FlowBlock<OutboxCommand<C>, OutboxWrite<C, E>> =
    FlowBlock.sync("build-event") { (command) -> OutboxWrite(command, eventFor(command)) }
