package pers.yurvnick.reactive.blueprint.core

import reactor.core.publisher.Mono

/**
 * Входящее сообщение для обработки с учётом повторных доставок.
 *
 * @property eventId Идентификатор события, по которому можно распознать повтор.
 * @property payload Команда, которую получит обработчик входящих сообщений.
 */
data class Delivery<E>(val eventId: String, val payload: E)

/**
 * Сведения об отказе для очереди необработанных сообщений (DLQ).
 *
 * @property eventId Идентификатор исходного события. По нему можно найти сообщение и распознать повтор.
 * @property frames Отметки от места, где возникла ошибка, до выхода из шага.
 * @property code Код первичной причины.
 * @property violations Нарушения правил валидации, если команда была отклонена по этой причине.
 */
data class DeadLetter(
    val eventId: String,
    val frames: List<ErrorFrame>,
    val code: String = frames.firstOrNull()?.code ?: "OPERATION_FAILED",
    val violations: List<Violation> = emptyList()
)

/** Итог обработки сообщения. Транспорт может подтвердить исходную запись после этого результата. */
enum class DeliveryResult {
    /** Изменения по сообщению сохранены впервые. */
    APPLIED,

    /** Сообщение уже было обработано. */
    DUPLICATE,

    /** Брокер подтвердил публикацию в DLQ. */
    DEAD_LETTERED
}

/**
 * Сохраняет результат обработки и идентификатор сообщения в одной транзакции.
 * Повтор можно распознать по ключу, область уникальности которого выбирает приложение.
 */
fun interface Inbox<E> {
    /**
     * Возвращает `true` после фиксации результата и записи в журнале входящих сообщений.
     * Для обработанного ранее сообщения возвращает `false`. При откате передаёт ошибку.
     */
    fun applyOnce(event: Delivery<E>): Mono<Boolean>
}

/** Публикует необрабатываемые сообщения в DLQ. Для сопоставления повторных отправок используйте [DeadLetter.eventId]. */
fun interface DeadLetters {
    /** Завершается только после подтверждения публикации брокером. */
    fun publish(letter: DeadLetter): Mono<Void>
}

/**
 * Обрабатывает сообщение один раз по его ключу. Результат появляется после сохранения покупки
 * или после подтверждённой публикации в DLQ.
 *
 * Например, обработчик Kafka передаёт идентификатор события как ключ входящей записи:
 * ```kotlin
 * val flow = DeliveryFlow("orders", inbox, deadLetters, ::isPoison, steps)
 * flow.handle(Delivery(eventId, command), acknowledge)
 * ```
 *
 * [Inbox] атомарно фиксирует результат и факт обработки. [asBlock] позволяет включить этот паттерн
 * в цепочку с её исполнителем и контекстом. [handle] вызывает переданную операцию
 * подтверждения для нового сообщения и повтора после ответа [Inbox]. Ветка постоянного отказа сначала
 * выполняет блок публикации в [DeadLetters], затем формирует результат. Сбой публикации или подтверждения
 * передаётся вызывающему. Повторная доставка может снова создать запись в DLQ с тем же идентификатором.
 *
 * Адаптеры распознают ошибки, управляют транзакцией и публикуют сообщения. Порядок обработки
 * и фиксацию смещений в партиции определяет Kafka consumer.
 *
 * @param inbox Блок обработки одной записи. Может быть целым сервисом, который возвращает
 *     `true` после фиксации результата или `false` для уже обработанной записи.
 * @param dlqRetry Подходит, если адаптер гарантирует идемпотентную публикацию. Для этого недостаточно
 *     одного и того же идентификатора сообщения.
 * @param deadLetterReport Определяет, можно ли завершить обработку через DLQ, и формирует отчёт.
 *     Если вернулся `null`, ошибка передаётся транспорту для повторной доставки.
 */
class DeliveryFlow<E>(
    private val name: String,
    private val inbox: FlowBlock<Delivery<E>, Boolean>,
    deadLetters: DeadLetters,
    private val steps: StepExecutor,
    dlqRetry: RetryPolicy? = null,
    private val deadLetterReport: (FlowFailure) -> FailureReport?
) {
    init {
        require(!inbox.isStreaming) { "Обработка одной записи inbox должна возвращать не более одного результата" }
    }

    private val inboxResult = FlowBlock.sync<Boolean, DeliveryResult>("inbox-result") { applied ->
        if (applied) DeliveryResult.APPLIED else DeliveryResult.DUPLICATE
    }
    private val publish = FlowBlock.effect("publish-dlq", dlqRetry, deadLetters::publish)
    private val publishedResult = FlowBlock.sync<DeadLetter, DeliveryResult>("dlq-result") {
        DeliveryResult.DEAD_LETTERED
    }

    /**
     * Собирает блок inbox из порта. [inboxRetry] можно задать для повторной обработки
     * с тем же идентификатором, если порт фиксирует результат идемпотентно.
     */
    constructor(
        name: String,
        inbox: Inbox<E>,
        deadLetters: DeadLetters,
        steps: StepExecutor,
        inboxRetry: RetryPolicy? = null,
        dlqRetry: RetryPolicy? = null,
        deadLetterReport: (FlowFailure) -> FailureReport?
    ) : this(
        name,
        FlowBlock.write("apply-once", inboxRetry, inbox::applyOnce),
        deadLetters,
        steps,
        dlqRetry,
        deadLetterReport
    )

    /** Собирает стандартный отчёт, если заданная проверка распознала постоянный отказ. */
    constructor(
        name: String,
        inbox: Inbox<E>,
        deadLetters: DeadLetters,
        classifyAsPoison: (FlowFailure) -> Boolean,
        steps: StepExecutor,
        inboxRetry: RetryPolicy? = null,
        dlqRetry: RetryPolicy? = null
    ) : this(name, inbox, deadLetters, steps, inboxRetry, dlqRetry, { failure ->
        if (classifyAsPoison(failure)) FailureReport.from(failure) else null
    })

    /**
     * Встраивает обработку записи в другую цепочку. Результат появляется после фиксации в inbox
     * или подтверждения публикации в DLQ. Kafka может подтвердить исходную запись после
     * успешного завершения всей внешней цепочки.
     */
    fun asBlock(name: String): FlowBlock<Delivery<E>, DeliveryResult> =
        FlowBlock.composed(name) { _, event -> this@DeliveryFlow.process(event, this) }

    /** Начинает обработку при подписке. [acknowledge] завершается после подтверждения доставки источнику. */
    fun handle(event: Delivery<E>, acknowledge: () -> Mono<Void>): Mono<DeliveryResult> {
        val confirm = FlowBlock.effect<DeliveryResult>("acknowledge") { acknowledge() }
        return steps.flow(name) { steps.append(name, apply(event, steps), confirm) }
    }

    /**
     * Обрабатывает запись при подписке и возвращает исход после сохранения или подтверждения DLQ.
     * Подходит для транспорта, который подтверждает запись по успешному завершению асинхронного результата.
     */
    fun process(event: Delivery<E>): Mono<DeliveryResult> = process(event, steps)

    private fun process(event: Delivery<E>, executor: StepExecutor): Mono<DeliveryResult> =
        executor.flow(name) { apply(event, executor) }

    private fun apply(event: Delivery<E>, executor: StepExecutor): Mono<DeliveryResult> {
        val applied = executor.execute(name, inbox, event)
            .switchIfEmpty(Mono.error { IllegalStateException("Inbox не вернул результат обработки") })
        return executor.append(name, applied, inboxResult).onErrorResume(FlowFailure::class.java) { failure ->
            val report = deadLetterReport(failure) ?: return@onErrorResume Mono.error(failure)
            val letter = DeadLetter(event.eventId, report.frames, report.code, report.violations)
            val confirmed = executor.execute(name, publish, letter).onErrorMap(FlowFailure::class.java) {
                FlowFailure(failure.frames + it.frames, it.cause ?: it)
            }
            executor.append(name, confirmed, publishedResult)
        }
    }
}
