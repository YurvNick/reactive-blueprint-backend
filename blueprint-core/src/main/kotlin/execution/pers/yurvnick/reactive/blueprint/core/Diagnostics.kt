package pers.yurvnick.reactive.blueprint.core

import reactor.core.publisher.Flux
import reactor.core.publisher.Mono
import reactor.util.context.ContextView

/** Ошибка с постоянным кодом, по которому её можно распознать в журнале или в ответе клиенту. */
interface CodedFailure {
    /** Код, который можно передать клиенту или записать в DLQ. */
    val code: String
}

/**
 * Отметка об ошибке на одном уровне обработки. Она может попасть в HTTP-ответ или в DLQ,
 * поэтому указывайте только заранее известные имена и коды.
 *
 * @property component Адаптер или слой, который обнаружил ошибку.
 * @property operation Имя операции в этом слое.
 * @property code Код ошибки для программной обработки.
 */
data class ErrorFrame(val component: String, val operation: String, val code: String)

/**
 * Хранит исходное исключение и путь, который оно прошло до выхода из цепочки.
 * Например, к коду SQLSTATE можно добавить имя шага записи и имя цепочки.
 *
 * @property frames Список отметок, начиная с места, где возникла ошибка.
 * @param cause Исходное исключение. Доступно через `cause`.
 */
open class FlowFailure(
    val frames: List<ErrorFrame>,
    cause: Throwable
) : RuntimeException(frames.first().code, cause) {
    /** Добавляет отметку текущего слоя и сохраняет исходное исключение. */
    fun at(component: String, operation: String, code: String): FlowFailure =
        FlowFailure(frames + ErrorFrame(component, operation, code), cause ?: this)
}

/**
 * Помечает сбой на границе интеграции, чтобы вызывающий код мог отличить его от ошибки другого адаптера.
 * Например, `integration("postgres", "insert-order", ::sqlCode) { repository.insert(order) }`.
 *
 * Вызывает операцию при подписке. Если ошибка уже содержит диагностические отметки, передаёт её дальше.
 */
fun <T : Any> integration(
    component: String,
    operation: String,
    classify: (Throwable) -> String?,
    invoke: () -> Mono<T>
): Mono<T> = Mono.defer(invoke).onErrorMap { error ->
    if (error is FlowFailure) error
    else FlowFailure(listOf(ErrorFrame(component, operation, classify(error) ?: "INTEGRATION_FAILED")), error)
}

/** Возвращает существующий [FlowFailure] или добавляет первую диагностическую отметку для шага. */
internal fun Throwable.toFlowFailure(step: String): FlowFailure = when (this) {
    is FlowFailure -> this
    else -> FlowFailure(
        listOf(ErrorFrame("operation", step, (this as? CodedFailure)?.code ?: "OPERATION_FAILED")),
        this
    )
}

/**
 * Связывает записи об одном запросе или сообщении. Установите контекст на входе через [propagate],
 * и шаги смогут прочитать идентификатор из Reactor Context.
 *
 * @property correlationId Идентификатор запроса или сообщения.
 */
data class ExecutionContext(val correlationId: String) {
    /** Передаёт идентификатор операциям, которые выполняются при подписке на этот [Mono]. */
    fun <T> propagate(publisher: Mono<T>): Mono<T> = publisher.contextWrite { it.put(Key, this) }

    /** Передаёт один идентификатор всем операциям при подписке на этот [Flux]. */
    fun <T> propagate(publisher: Flux<T>): Flux<T> = publisher.contextWrite { it.put(Key, this) }

    /** Даёт доступ к контексту текущей подписки. */
    companion object {
        private object Key

        /** Читает контекст текущей подписки или возвращает `null`, если контекст не задан. */
        fun current(context: ContextView): ExecutionContext? =
            context.getOrDefault<ExecutionContext>(Key, null)

        /** Возвращает идентификатор для журнала шагов и повторных попыток. */
        internal fun correlationId(context: ContextView): String? = current(context)?.correlationId
    }
}
