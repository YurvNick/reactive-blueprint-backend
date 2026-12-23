package pers.yurvnick.reactive.blueprint.starter

import pers.yurvnick.reactive.blueprint.core.AsyncTasks
import pers.yurvnick.reactive.blueprint.core.AtomicOutboxWrite
import pers.yurvnick.reactive.blueprint.core.CacheAside
import pers.yurvnick.reactive.blueprint.core.CachePort
import pers.yurvnick.reactive.blueprint.core.DeadLetters
import pers.yurvnick.reactive.blueprint.core.Delivery
import pers.yurvnick.reactive.blueprint.core.DeliveryFlow
import pers.yurvnick.reactive.blueprint.core.Effect
import pers.yurvnick.reactive.blueprint.core.FailureReport
import pers.yurvnick.reactive.blueprint.core.FlowFailure
import pers.yurvnick.reactive.blueprint.core.FlowBlock
import pers.yurvnick.reactive.blueprint.core.Inbox
import pers.yurvnick.reactive.blueprint.core.IndependentResults
import pers.yurvnick.reactive.blueprint.core.OutboxEvent
import pers.yurvnick.reactive.blueprint.core.OutboxRelay
import pers.yurvnick.reactive.blueprint.core.PendingOutbox
import pers.yurvnick.reactive.blueprint.core.Polling
import pers.yurvnick.reactive.blueprint.core.Reconciliation
import pers.yurvnick.reactive.blueprint.core.RetryPolicy
import pers.yurvnick.reactive.blueprint.core.Saga
import pers.yurvnick.reactive.blueprint.core.SagaAction
import pers.yurvnick.reactive.blueprint.core.SagaStep
import pers.yurvnick.reactive.blueprint.core.StepExecutor
import pers.yurvnick.reactive.blueprint.core.TaskQueue
import pers.yurvnick.reactive.blueprint.core.TransactionalOutbox
import pers.yurvnick.reactive.blueprint.core.TransactionalOutboxResult
import pers.yurvnick.reactive.blueprint.core.Versioned
import reactor.core.publisher.Mono
import java.time.Duration

/**
 * Собирает сценарии и типовые операции из функций приложения. Общий исполнитель ведёт
 * журнал, связывает шаги с запросом и добавляет к ошибке сведения о месте сбоя.
 */
open class BlueprintPatterns(
    private val executor: StepExecutor,
    private val properties: BlueprintStarterProperties,
    private val classifier: BlueprintRetryClassifier
) {
    /**
     * Собирает реактивный сервис из блоков с общим DTO и отдельного блока результата.
     * Его можно вызвать из HTTP, Kafka или фонового задания. Исполнитель запускает блоки
     * при подписке, а [result] получает состояние после успешного завершения всех блоков.
     */
    fun <S : Any, R : Any> service(
        name: String,
        blocks: List<Step<S>>,
        result: FlowBlock<S, R>
    ): ReactiveChain<S, R> = ReactiveChain.fromSteps(name, blocks, result, executor, ::retry)

    /**
     * Собирает сервис непосредственно из исполняемых блоков. В список можно включить блок
     * порта, готового паттерна или вложенного сервиса. [result] получает итоговое состояние.
     */
    fun <S : Any, R : Any> service(
        name: String,
        result: FlowBlock<S, R>,
        vararg blocks: FlowBlock<S, S>
    ): ReactiveChain<S, R> = ReactiveChain.fromBlocks(name, blocks.toList(), result, executor)

    /**
     * Собирает сервис с обычной функцией ответа. [reply] получает итоговое состояние.
     * Если ответ равен `null`, цепочка завершается без значения.
     */
    fun <S : Any, R : Any> chain(
        name: String,
        steps: List<Step<S>>,
        replyName: String = "reply",
        reply: (S) -> R?
    ): ReactiveChain<S, R> = service(name, steps, Step.reply(replyName, reply))

    /**
     * Собирает сценарий из обычных функций и вызовов реактивных портов. Сохраняйте результаты
     * чтения в локальных переменных и выбирайте дальнейшие действия с помощью `if`, `when`
     * или `try/catch`. Такой сценарий удобно читать, если его ход зависит от данных.
     */
    fun <I : Any, O : Any> workflow(
        name: String,
        action: suspend WorkflowSteps.(I) -> O?
    ): ReactiveWorkflow<I, O> = ReactiveWorkflow(name, executor, ::retry, action)

    /**
     * Создаёт правила повтора для операции с разрешением [specification].
     * Чтобы задать свои правила для всего приложения, переопределите этот метод в своём бине.
     */
    open fun retry(specification: StepRetry): RetryPolicy =
        RetryPolicy(properties.retry.maxRetries, properties.retry.firstBackoff,
            specification.transient ?: classifier::isTransient, properties.retry.jitter)

    /**
     * Собирает обработку входящего сообщения с журналом inbox и отправкой отказов в DLQ.
     * Включайте повторы записи или публикации, только если адаптер гарантирует идемпотентность.
     * Использует стандартный отчёт для причин, по которым [classifyAsPoison] вернул `true`.
     */
    fun <E> delivery(
        name: String,
        inbox: Inbox<E>,
        deadLetters: DeadLetters,
        classifyAsPoison: (FlowFailure) -> Boolean,
        inboxRetry: StepRetry? = null,
        dlqRetry: StepRetry? = null
    ): DeliveryFlow<E> = DeliveryFlow(
        name, inbox, deadLetters, classifyAsPoison, executor,
        mutationRetry(inboxRetry), mutationRetry(dlqRetry)
    )

    /**
     * Собирает inbox и DLQ с общим обработчиком ошибок приложения.
     * Передайте [deadLetterReport], который возвращает отчёт для постоянного отказа
     * или `null`, если исходная запись должна остаться неподтверждённой.
     */
    fun <E> delivery(
        name: String,
        inbox: Inbox<E>,
        deadLetters: DeadLetters,
        inboxRetry: StepRetry? = null,
        dlqRetry: StepRetry? = null,
        deadLetterReport: (FlowFailure) -> FailureReport?
    ): DeliveryFlow<E> = DeliveryFlow(
        name, inbox, deadLetters, executor,
        mutationRetry(inboxRetry), mutationRetry(dlqRetry), deadLetterReport
    )

    /**
     * Собирает доставку с готовым блоком inbox. Блок может быть вложенным сервисом,
     * который возвращает признак первой успешной обработки. Повторы задаются на его портах.
     */
    fun <E> delivery(
        name: String,
        inbox: FlowBlock<Delivery<E>, Boolean>,
        deadLetters: DeadLetters,
        dlqRetry: StepRetry? = null,
        deadLetterReport: (FlowFailure) -> FailureReport?
    ): DeliveryFlow<E> = DeliveryFlow(
        name, inbox, deadLetters, executor, mutationRetry(dlqRetry), deadLetterReport
    )

    /**
     * Сохраняет изменение и событие в одной транзакции. Подходит, когда в ответе нужно само
     * сохранённое событие. Если нужен результат записи, например отметка о повторе, используйте [outboxResult].
     */
    fun <C, E> outbox(
        store: AtomicOutboxWrite<C, E>,
        eventFor: (C) -> OutboxEvent<E>,
        commitRetry: StepRetry? = null
    ): TransactionalOutbox<C, E> = TransactionalOutbox(store, eventFor, executor, mutationRetry(commitRetry))

    /**
     * Сохраняет изменение и событие в одной транзакции и отдаёт результат записи.
     * Например, приложению важно знать, создан ли заказ сейчас или он уже существовал.
     * Повтор допустим, если адаптер безопасно принимает тот же ключ операции.
     */
    fun <C, E, R : Any> outboxResult(
        commit: (C, OutboxEvent<E>) -> Mono<R>,
        eventFor: (C) -> OutboxEvent<E>,
        commitRetry: StepRetry? = null
    ): TransactionalOutboxResult<C, E, R> =
        TransactionalOutboxResult(commit, eventFor, executor, mutationRetry(commitRetry))

    /**
     * Публикует события, которые уже зафиксированы в базе. Публикацию можно продолжить
     * после перезапуска. Отметка об отправке записывается после подтверждения от брокера.
     * По идентификатору события получатель может распознать повтор.
     */
    fun <E> relay(
        store: PendingOutbox<E>,
        publish: (OutboxEvent<E>) -> Mono<Void>,
        publishRetry: StepRetry? = null,
        markSentRetry: StepRetry? = null
    ): OutboxRelay<E> = OutboxRelay(store, publish, executor, mutationRetry(publishRetry), mutationRetry(markSentRetry))

    /**
     * Собирает многоэтапную операцию, например резерв и оплату товара. Если шаги выполняются
     * в разных системах, сага может отменить подтверждённые действия при явном отказе.
     * При неизвестном результате понадобится сверка.
     */
    fun <S : Any> saga(name: String, actions: List<SagaAction<S>>): Saga<S> = Saga(name, actions.toList(), executor)

    /** Собирает сагу из пар блоков действия и компенсации, выполняемых общим исполнителем. */
    fun <S : Any> saga(name: String, vararg blocks: SagaStep<S>): Saga<S> =
        Saga.fromBlocks(name, blocks.toList(), executor)

    /**
     * Подтверждает приём задания после записи в очередь и даёт клиенту ссылку на его состояние.
     * Подходит для долгих операций. Чтение состояния можно повторять, а для повторного приёма
     * задания нужна отдельная гарантия идемпотентности.
     */
    fun <C, R> asyncTasks(
        queue: TaskQueue<C, R>,
        statusRetry: StepRetry? = null,
        statusUrl: (String) -> String
    ): AsyncTasks<C, R> = AsyncTasks(queue, executor, readRetry(statusRetry), statusUrl)

    /**
     * Собирает пакетную обработку независимых операций. Например, при импорте строк одна
     * ошибка попадает в отчёт, а остальные записи обрабатываются дальше с ограниченным параллелизмом.
     */
    fun batch(): IndependentResults = IndependentResults(executor)

    /**
     * Периодически проверяет состояние задания во внешнем API. Общий срок включает паузы,
     * получение ответа и допустимые повторы чтения.
     */
    fun polling(interval: Duration, deadline: Duration, statusRetry: StepRetry? = null): Polling =
        Polling(interval, deadline, readRetry = readRetry(statusRetry), executor = executor)

    /**
     * Сначала проверяет кэш, чтобы сократить обращения к хранилищу. Если записи нет, читает
     * основной источник. [recoverable] определяет, при каких ошибках кэш можно обойти.
     * Сроком хранения и обновлением записей управляет адаптер.
     */
    fun <K, V : Any> cacheAside(
        cache: CachePort<K, V>,
        source: (K) -> Mono<V>,
        recoverable: (Throwable) -> Boolean,
        cacheReadRetry: StepRetry? = null,
        sourceReadRetry: StepRetry? = null,
        cacheWriteRetry: StepRetry? = null
    ): CacheAside<K, V> = CacheAside(
        cache, source, recoverable, executor,
        readRetry(cacheReadRetry), readRetry(sourceReadRetry), mutationRetry(cacheWriteRetry)
    )

    /**
     * Сверяет данные основного источника и копии, например каталога и поискового индекса.
     * В рабочем режиме перед записью адаптер проверяет версию копии. В пробном режиме
     * сверка сообщает о расхождении.
     */
    fun <K, V : Any> reconciliation(
        authoritative: (K) -> Mono<V>,
        observed: (K) -> Mono<Versioned<V>>,
        repairIfVersion: (K, Long, V) -> Mono<Boolean>,
        authoritativeRetry: StepRetry? = null,
        observedRetry: StepRetry? = null,
        equivalent: (V, V) -> Boolean = { left, right -> left == right }
    ): Reconciliation<K, V> = Reconciliation(
        authoritative, observed, repairIfVersion, executor,
        readRetry(authoritativeRetry), readRetry(observedRetry), equivalent
    )

    private fun readRetry(specification: StepRetry?): RetryPolicy? = specification?.let {
        require(it.effect == Effect.READ_ONLY) { "Для чтения требуется разрешение StepRetry.readOnly" }
        retry(it)
    }

    private fun mutationRetry(specification: StepRetry?): RetryPolicy? = specification?.let {
        require(it.effect == Effect.IDEMPOTENT) { "Для повтора записи нужна гарантия идемпотентности порта" }
        retry(it)
    }
}
