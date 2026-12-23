package pers.yurvnick.reactive.blueprint.core

import org.slf4j.LoggerFactory
import reactor.core.Exceptions
import reactor.core.publisher.Flux
import reactor.core.publisher.Mono
import reactor.core.publisher.SignalType
import reactor.core.scheduler.Scheduler
import java.util.concurrent.atomic.AtomicBoolean

/**
 * Событие шага. `EMPTY` означает завершение без результата. Для [StepExecutor.effect] такое
 * завершение считается успехом (`SUCCESS`). `RETRY` означает, что запланирована новая попытка.
 */
enum class StepEvent {
    /** Начало выполнения при подписке или обычном вызове. */
    START,

    /** Получено значение или успешно выполнено действие. */
    SUCCESS,

    /** Операция завершилась ошибкой. */
    ERROR,

    /** Операция завершилась без значения. */
    EMPTY,

    /** Подписчик отменил выполнение. */
    CANCEL,

    /** Политика запланировала следующую попытку. */
    RETRY
}

/** Уровень события в журнале. `OFF` отключает запись. */
enum class LogLevel {
    /** Наиболее подробный режим. */
    TRACE,

    /** Диагностика выполнения шагов. */
    DEBUG,

    /** События штатного выполнения. */
    INFO,

    /** Предупреждение или сбой, с которым шаг может справиться. */
    WARN,

    /** Сбой, требующий внимания. */
    ERROR,

    /** Событие исключено из журнала. */
    OFF
}

/**
 * Запись, по которой можно найти шаг в журнале, связать его с запросом и оценить время выполнения.
 *
 * @property flow Имя цепочки.
 * @property step Имя шага.
 * @property event Событие шага.
 * @property level Уровень записи.
 * @property correlationId Идентификатор запроса или сообщения, если он задан.
 * @property elapsedNanos Время с начала шага в наносекундах, если оно измерено для этого события.
 * @property code Первый диагностический код, если шаг завершился ошибкой.
 */
data class StepLog(
    val flow: String,
    val step: String,
    val event: StepEvent,
    val level: LogLevel,
    val correlationId: String?,
    val elapsedNanos: Long?,
    val code: String? = null
)

/** Выбирает уровень записи. Настройка шага имеет приоритет над настройками цепочки и значениями по умолчанию. */
class LoggingPolicy(
    private val defaults: Map<StepEvent, LogLevel> = mapOf(
        StepEvent.START to LogLevel.DEBUG,
        StepEvent.SUCCESS to LogLevel.DEBUG,
        StepEvent.ERROR to LogLevel.WARN,
        StepEvent.EMPTY to LogLevel.DEBUG,
        StepEvent.CANCEL to LogLevel.DEBUG,
        StepEvent.RETRY to LogLevel.WARN
    ),
    private val flows: Map<String, Map<StepEvent, LogLevel>> = emptyMap(),
    private val steps: Map<Pair<String, String>, Map<StepEvent, LogLevel>> = emptyMap()
) {
    /** Проверяет настройки шага, цепочки и значения по умолчанию. Если уровень нигде не задан, возвращает [LogLevel.OFF]. */
    fun level(flow: String, step: String, event: StepEvent): LogLevel =
        steps[flow to step]?.get(event) ?: flows[flow]?.get(event) ?: defaults[event] ?: LogLevel.OFF
}

/**
 * Записывает ход выполнения, время и идентификатор запроса. При сбое добавляет к исключению имя шага.
 *
 * Например, внутри реактивной цепочки обычная функция может рассчитать заказ, а репозиторий — сохранить его:
 * ```kotlin
 * steps.flowWithContext("create-order") { context ->
 *     val order = steps.compute("create-order", "calculate", context) { rules.calculate(command) }
 *     steps.run("create-order", "save") { repository.save(order) }
 * }
 * ```
 *
 * [compute] возвращает значение Kotlin. Для операций ввода-вывода используйте [run] с [Mono],
 * [stream] с [Flux] или [effect], если достаточно завершения без значения. [blocking] запускает
 * блокирующий вызов на выделенном планировщике. [sync] нужен, когда обычная функция должна
 * выполниться только при подписке и вернуть [Mono].
 */
class StepExecutor(
    private val policy: LoggingPolicy = LoggingPolicy(),
    private val observer: (StepLog) -> Unit = Slf4jStepObserver::record
) {
    /** Выполняет один блок при подписке. Для блока с несколькими результатами используйте [executeStream]. */
    fun <I : Any, O : Any> execute(flow: String, block: FlowBlock<I, O>, input: I): Mono<O> =
        when (val operation = block.operation) {
            is FlowBlock.KotlinCall -> append(flow, Mono.just(input), block)
            is FlowBlock.MonoCall ->
                if (block.skip == null) operation.run(this, flow, input)
                else Mono.deferContextual { context ->
                    runMonoBlock(
                        flow,
                        block,
                        operation,
                        input,
                        ExecutionContext.current(context)
                    )
                }

            is FlowBlock.StreamCall -> streamRequiresFlux(block)
        }

    /** Выполняет блок для одного входа и передаёт все результаты подписчику. */
    fun <I : Any, O : Any> executeStream(flow: String, block: FlowBlock<I, O>, input: I): Flux<O> =
        when (val operation = block.operation) {
            is FlowBlock.StreamCall ->
                if (block.skip == null) operation.run(this, flow, input)
                else Flux.deferContextual { context ->
                    runStreamBlock(flow, block, operation, input, ExecutionContext.current(context))
                }

            else -> append(flow, Flux.just(input), block)
        }

    /** Присоединяет блок к одному значению. Обычная функция исполняется в операторе Reactor. */
    fun <I : Any, O : Any> append(flow: String, upstream: Mono<I>, block: FlowBlock<I, O>): Mono<O> =
        when (val operation = block.operation) {
            is FlowBlock.KotlinCall -> upstream.handle { input, sink ->
                val context = ExecutionContext.current(sink.contextView())
                computeBlock(flow, block, input, context, operation.call)?.let(sink::next)
            }

            is FlowBlock.MonoCall ->
                if (block.skip == null) upstream.flatMap { input -> operation.run(this, flow, input) }
                else upstream.transformDeferredContextual { source, context ->
                    val execution = ExecutionContext.current(context)
                    source.flatMap { input -> runMonoBlock(flow, block, operation, input, execution) }
                }

            is FlowBlock.StreamCall -> streamRequiresFlux(block)
        }

    /**
     * Присоединяет блок к потоку. Реактивные вызовы обрабатывают входы по очереди,
     * а потоковый блок может вернуть несколько результатов для каждого входа.
     */
    fun <I : Any, O : Any> append(flow: String, upstream: Flux<I>, block: FlowBlock<I, O>): Flux<O> =
        when (val operation = block.operation) {
            is FlowBlock.KotlinCall -> upstream.handle { input, sink ->
                val context = ExecutionContext.current(sink.contextView())
                computeBlock(flow, block, input, context, operation.call)?.let(sink::next)
            }

            is FlowBlock.MonoCall ->
                if (block.skip == null) upstream.concatMap { input -> operation.run(this, flow, input) }
                else upstream.transformDeferredContextual { source, context ->
                    val execution = ExecutionContext.current(context)
                    source.concatMap { input -> runMonoBlock(flow, block, operation, input, execution) }
                }

            is FlowBlock.StreamCall ->
                if (block.skip == null) upstream.concatMap { input -> operation.run(this, flow, input) }
                else upstream.transformDeferredContextual { source, context ->
                    val execution = ExecutionContext.current(context)
                    source.concatMap { input ->
                        runStreamBlock(flow, block, operation, input, execution)
                    }
                }
        }

    private fun <I : Any, O : Any> runMonoBlock(
        flow: String,
        block: FlowBlock<I, O>,
        operation: FlowBlock.MonoCall<I, O>,
        input: I,
        context: ExecutionContext?
    ): Mono<O> = skipped(flow, block, input, context)?.let { Mono.just(it) } ?: operation.run(this, flow, input)

    private fun <I : Any, O : Any> runStreamBlock(
        flow: String,
        block: FlowBlock<I, O>,
        operation: FlowBlock.StreamCall<I, O>,
        input: I,
        context: ExecutionContext?
    ): Flux<O> = skipped(flow, block, input, context)?.let { Flux.just(it) } ?: operation.run(this, flow, input)

    private fun <I : Any, O : Any> computeBlock(
        flow: String,
        block: FlowBlock<I, O>,
        input: I,
        context: ExecutionContext?,
        call: (I) -> O?
    ): O? = skipped(flow, block, input, context) ?: compute(flow, block.name, context) { call(input) }

    private fun <I : Any, O : Any> skipped(
        flow: String,
        block: FlowBlock<I, O>,
        input: I,
        context: ExecutionContext?
    ): O? = try {
        block.skip?.invoke(input)
    } catch (error: Throwable) {
        compute(flow, block.name, context) { throw error }
    }

    private fun <O : Any> streamRequiresFlux(block: FlowBlock<*, O>): Mono<O> =
        Mono.error { IllegalArgumentException("Для потокового блока «${block.name}» требуется Flux") }

    /** Выполняет обычную функцию в текущем потоке, записывает результат шага и возвращает значение Kotlin. */
    fun <T> compute(flow: String, step: String, context: ExecutionContext?, invoke: () -> T): T {
        val record = start(flow, step, context?.correlationId)
        val value = try {
            invoke()
        } catch (error: Throwable) {
            Exceptions.throwIfFatal(error)
            val failure = error.atStep(step)
            record(StepEvent.ERROR, code(failure))
            throw failure
        }
        record(StepEvent.SUCCESS, null)
        return value
    }

    /** Упаковывает обычную функцию в [Mono] и вызывает её при подписке. */
    fun <T : Any> sync(flow: String, step: String, invoke: () -> T): Mono<T> =
        run(flow, step) { Mono.fromCallable { invoke() } }

    /** Запускает блокирующий вызов на переданном [Scheduler]. Параметры пула задаёт вызывающий код. */
    fun <T : Any> blocking(flow: String, step: String, scheduler: Scheduler, invoke: () -> T): Mono<T> =
        run(flow, step) { Mono.fromCallable { invoke() }.subscribeOn(scheduler) }

    /**
     * Вызывает [invoke] при подписке. Пропускает значение, пустое завершение и отмену.
     * При ошибке добавляет имя этапа, на котором произошёл сбой.
     */
    fun <T : Any> run(flow: String, step: String, invoke: () -> Mono<T>): Mono<T> =
        observeMono(flow, step, StepEvent.EMPTY, invoke)

    /**
     * Записывает результат вызова и обогащения общего состояния как один шаг. Пустой ответ
     * передаётся в [enrich] как `null`. После успешного обогащения шаг записывает `SUCCESS`
     * для полученного значения и `EMPTY` для пустого ответа. [recover] обрабатывает записанный
     * сбой вызова после исчерпания повторов. Ошибка самого [enrich] завершает шаг.
     */
    fun <T : Any, R : Any> project(
        flow: String,
        step: String,
        invoke: () -> Mono<T>,
        recover: ((FlowFailure) -> R)?,
        enrich: (T?) -> R
    ): Mono<R> = Mono.deferContextual { context ->
        val record = terminalRecord(start(flow, step, ExecutionContext.correlationId(context)))
        Mono.defer(invoke).materialize().map { signal ->
            val failure = signal.throwable?.let { error ->
                Exceptions.throwIfFatal(error)
                error.atStep(step).also { record(StepEvent.ERROR, code(it)) }
            }
            val value = try {
                if (failure == null) enrich(signal.get())
                else recover?.invoke(failure) ?: throw failure
            } catch (error: Throwable) {
                if (error === failure) throw error
                Exceptions.throwIfFatal(error)
                throw error.atStep(step).also { record(StepEvent.ERROR, code(it)) }
            }
            if (failure == null) record(if (signal.isOnComplete) StepEvent.EMPTY else StepEvent.SUCCESS, null)
            value
        }.doFinally { if (it == SignalType.CANCEL) record(StepEvent.CANCEL, null) }
    }

    /** Считает успешное завершение [Mono] результатом шага. Подходит для записи или подтверждения доставки. */
    fun effect(flow: String, step: String, invoke: () -> Mono<Void>): Mono<Void> =
        observeMono(flow, step, StepEvent.SUCCESS, invoke)

    /** Записывает результат [Mono]. [emptyEvent] определяет, считать ли завершение без значения успехом. */
    private fun <T : Any> observeMono(
        flow: String,
        step: String,
        emptyEvent: StepEvent,
        invoke: () -> Mono<T>
    ): Mono<T> = Mono.deferContextual { context ->
        val record = terminalRecord(start(flow, step, ExecutionContext.correlationId(context)))
        Mono.defer(invoke)
            .onErrorMap { it.atStep(step) }
            .doOnSuccess { record(if (it == null) emptyEvent else StepEvent.SUCCESS, null) }
            .doOnError { record(StepEvent.ERROR, code(it)) }
            .doFinally { if (it == SignalType.CANCEL) record(StepEvent.CANCEL, null) }
    }

    /**
     * Записывает ход выполнения [Flux] и передаёт подписчику поступающие элементы.
     * Запрос элементов и отмена доходят до источника. При сбое исключение получает имя шага.
     */
    fun <T : Any> stream(flow: String, step: String, invoke: () -> Flux<T>): Flux<T> =
        Flux.deferContextual { context ->
            val record = terminalRecord(start(flow, step, ExecutionContext.correlationId(context)))
            var emitted = false
            Flux.defer(invoke)
                .onErrorMap { it.atStep(step) }
                .doOnNext { emitted = true }
                .doOnComplete { record(if (emitted) StepEvent.SUCCESS else StepEvent.EMPTY, null) }
                .doOnError { record(StepEvent.ERROR, code(it)) }
                .doFinally { if (it == SignalType.CANCEL) record(StepEvent.CANCEL, null) }
        }

    /** Запускает цепочку при подписке на [Mono] и при сбое добавляет её имя к исключению. */
    fun <T : Any> flow(name: String, invoke: () -> Mono<T>): Mono<T> =
        Mono.defer(invoke).onErrorMap { it.toFlowFailure(name).at("flow", name, "FLOW_FAILED") }

    /** Передаёт контекст текущей подписки обычным функциям, которые вызываются внутри цепочки. */
    fun <T : Any> flowWithContext(name: String, invoke: (ExecutionContext?) -> Mono<T>): Mono<T> =
        Mono.deferContextual { context -> invoke(ExecutionContext.current(context)) }
            .onErrorMap { it.toFlowFailure(name).at("flow", name, "FLOW_FAILED") }

    /**
     * Запускает цепочку при подписке на [Flux]. При сбое добавляет к исключению имя цепочки.
     * Элементы, которые уже получил подписчик, остаются доступными.
     */
    fun <T : Any> flowStream(name: String, invoke: () -> Flux<T>): Flux<T> =
        Flux.defer(invoke).onErrorMap { it.toFlowFailure(name).at("flow", name, "FLOW_FAILED") }

    /** Записывает `START` и передаёт дальнейшим событиям шага общую точку отсчёта времени. */
    private fun start(flow: String, step: String, correlationId: String?): (StepEvent, String?) -> Unit {
        val startedAt = System.nanoTime()
        emit(flow, step, StepEvent.START, correlationId, null, null)
        return { event, code -> emit(flow, step, event, correlationId, System.nanoTime() - startedAt, code) }
    }

    private fun terminalRecord(record: (StepEvent, String?) -> Unit): (StepEvent, String?) -> Unit {
        val recorded = AtomicBoolean()
        return { event, code -> if (recorded.compareAndSet(false, true)) record(event, code) }
    }

    /** Берёт код первой отметки для журнала. */
    private fun code(error: Throwable): String? = (error as? FlowFailure)?.frames?.firstOrNull()?.code

    private fun Throwable.atStep(step: String): FlowFailure {
        val failure = toFlowFailure(step)
        return StepFailure(this, failure.frames + ErrorFrame("step", step, "STEP_FAILED"), failure.cause ?: failure)
    }

    /** Записывает `RETRY` по тем же настройкам, что и остальные события шага. */
    internal fun retry(flow: String, step: String, correlationId: String?, code: String?) =
        emit(flow, step, StepEvent.RETRY, correlationId, null, code)

    /** Определяет уровень события и при включённой записи передаёт его наблюдателю. */
    private fun emit(
        flow: String,
        step: String,
        event: StepEvent,
        correlationId: String?,
        elapsed: Long?,
        code: String?
    ) {
        val level = policy.level(flow, step, event)
        if (level != LogLevel.OFF) observer(StepLog(flow, step, event, level, correlationId, elapsed, code))
    }
}

/** Помнит сигнал порта, чтобы совместимый вызов мог снять только обёртку своего блока. */
internal class StepFailure(val original: Throwable, frames: List<ErrorFrame>, cause: Throwable) :
    FlowFailure(frames, cause)

private object Slf4jStepObserver {
    private val logger = LoggerFactory.getLogger("blueprint.steps")

    /** Передаёт в SLF4J имена операций, время выполнения и код ошибки. */
    fun record(record: StepLog) {
        logger.atLevel(org.slf4j.event.Level.valueOf(record.level.name))
            .log(
                "flow={} step={} event={} trace={} elapsed_ns={} code={}",
                record.flow, record.step, record.event, record.correlationId, record.elapsedNanos, record.code
            )
    }
}
