package pers.yurvnick.reactive.blueprint.core

import reactor.core.publisher.Mono
import reactor.util.retry.Retry
import java.time.Duration

/**
 * Описывает, что произойдёт при повторном вызове. Чтение и запись с гарантией идемпотентности
 * можно повторять по правилам [RetryPolicy].
 */
enum class Effect {
    /** Чтение без побочного эффекта. */
    READ_ONLY,

    /** Повтор с тем же ключом оставляет систему в том же состоянии. */
    IDEMPOTENT,

    /** Повтор может создать дополнительный эффект. */
    NON_IDEMPOTENT
}

/**
 * Повторяет вызов после подходящей временной ошибки. Задержка между попытками растёт,
 * а случайный разброс не даёт клиентам повторять вызовы одновременно.
 *
 * Например, чтение котировки после HTTP 503 можно повторить через
 * `policy.execute(Effect.READ_ONLY, { partner.quote(order) })`. Для записи нужна гарантия
 * идемпотентности, например уникальный ключ операции. При включённых повторах
 * [Effect.NON_IDEMPOTENT] приводит к ошибке конфигурации. После последней попытки
 * вызывающий код получает её исходную ошибку. [step] также записывает повторы в журнал.
 */
class RetryPolicy(
    private val maxRetries: Long,
    private val firstBackoff: Duration,
    private val transient: (Throwable) -> Boolean,
    private val jitter: Double = 0.5
) {
    init {
        require(maxRetries >= 0)
        require(firstBackoff > Duration.ZERO)
        require(jitter in 0.0..1.0)
    }

    /**
     * Вызывает [invoke] при подписке и перед каждой новой попыткой.
     *
     * @param effect Гарантия операции при повторном вызове.
     * @param invoke Вызов, который создаёт реактивный источник для каждой попытки.
     * @param beforeRetry Получает ошибку последней попытки перед запланированным повтором.
     * @throws IllegalArgumentException Если включены повторы для [Effect.NON_IDEMPOTENT].
     */
    fun <T : Any> execute(
        effect: Effect,
        invoke: () -> Mono<T>,
        beforeRetry: (Throwable) -> Unit = {}
    ): Mono<T> {
        require(effect != Effect.NON_IDEMPOTENT || maxRetries == 0L) {
            "Повтор операции требует чтения без побочных эффектов или идемпотентности порта"
        }
        val source = Mono.defer(invoke)
        return if (maxRetries == 0L) source else source.retryWhen(
            Retry.backoff(maxRetries, firstBackoff).jitter(jitter)
                .filter { failure ->
                    val root = (failure as? FlowFailure)?.cause ?: failure
                    root !is SagaRejected && root !is InvalidCommand && transient(failure)
                }
                .doBeforeRetry { beforeRetry(it.failure()) }
                .onRetryExhaustedThrow { _, signal -> signal.failure() }
        )
    }

    /**
     * Запускает шаг с повторами и связывает события `RETRY` с запросом или сообщением.
     * К итоговой ошибке [StepExecutor] добавляет имя шага.
     */
    fun <T : Any> step(
        executor: StepExecutor,
        flow: String,
        step: String,
        effect: Effect,
        invoke: () -> Mono<T>
    ): Mono<T> = executor.run(flow, step) { logged(executor, flow, step, effect, invoke) }

    /**
     * Повторяет только вызов порта. Обогащение состояния или обработка его окончательного
     * отказа происходит после этой политики и выполняется один раз.
     */
    fun <T : Any, R : Any> project(
        executor: StepExecutor,
        flow: String,
        step: String,
        effect: Effect,
        invoke: () -> Mono<T>,
        recover: ((FlowFailure) -> R)?,
        enrich: (T?) -> R
    ): Mono<R> = executor.project(flow, step, { logged(executor, flow, step, effect, invoke) }, recover, enrich)

    /**
     * Повторяет действие, для которого достаточно сигнала завершения. Пример — запись отметки об отправке.
     * Успешное завершение [Mono] без значения записывается как `SUCCESS`.
     */
    fun effect(
        executor: StepExecutor,
        flow: String,
        step: String,
        effect: Effect,
        invoke: () -> Mono<Void>
    ): Mono<Void> = executor.effect(flow, step) { logged(executor, flow, step, effect, invoke) }

    private fun <T : Any> logged(
        executor: StepExecutor,
        flow: String,
        step: String,
        effect: Effect,
        invoke: () -> Mono<T>
    ): Mono<T> =
        Mono.deferContextual { context ->
            val correlationId = ExecutionContext.correlationId(context)
            execute(effect, invoke) { error ->
                val code = (error as? FlowFailure)?.frames?.firstOrNull()?.code ?: (error as? CodedFailure)?.code
                executor.retry(flow, step, correlationId, code)
            }
        }
}

