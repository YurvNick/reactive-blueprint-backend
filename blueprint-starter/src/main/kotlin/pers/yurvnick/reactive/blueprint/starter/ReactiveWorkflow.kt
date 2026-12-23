package pers.yurvnick.reactive.blueprint.starter

import pers.yurvnick.reactive.blueprint.core.Effect
import pers.yurvnick.reactive.blueprint.core.ExecutionContext
import pers.yurvnick.reactive.blueprint.core.FlowBlock
import pers.yurvnick.reactive.blueprint.core.RetryPolicy
import pers.yurvnick.reactive.blueprint.core.StepExecutor
import kotlinx.coroutines.reactor.awaitSingle
import kotlinx.coroutines.reactor.awaitSingleOrNull
import kotlinx.coroutines.reactor.mono
import reactor.core.publisher.Mono
import java.util.UUID

/**
 * Сценарий, в котором обычный Kotlin сочетается с реактивным вводом-выводом. Вызовите порт
 * через [WorkflowSteps.await], проверьте полученные данные и выберите дальнейшее действие
 * с помощью `if`, `when` или `try/catch`. Отмена подписки отменяет корутину и вызов порта,
 * который она ждёт в этот момент.
 */
class ReactiveWorkflow<I : Any, O : Any> internal constructor(
    private val name: String,
    private val executor: StepExecutor,
    private val retryPolicy: (StepRetry) -> RetryPolicy,
    private val action: suspend WorkflowSteps.(I) -> O?
) {
    init {
        require(name.isNotBlank()) { "Укажите имя сценария" }
    }

    /**
     * Запускает сценарий заново при каждой подписке. Идентификатор для журнала берётся из
     * [correlationId] или из Reactor Context. Если идентификатор не задан, библиотека создаёт его.
     * Если сценарий вернул `null`, [Mono] завершается без значения.
     */
    fun execute(input: I, correlationId: String? = null): Mono<O> = execute(executor, input, correlationId)

    /**
     * Встраивает сценарий с корутинами как обычный блок с одним результатом.
     * Он наследует исполнитель и корреляцию родителя, а отмена доходит до текущего ожидания.
     */
    fun asBlock(name: String): FlowBlock<I, O> =
        FlowBlock.composed(name) { _, input -> this@ReactiveWorkflow.execute(this, input, null) }

    private fun execute(using: StepExecutor, input: I, correlationId: String?): Mono<O> =
        using.flowWithContext(name) { inherited ->
            val execution = correlationId?.let(::ExecutionContext) ?: inherited ?: ExecutionContext(UUID.randomUUID().toString())
            val steps = WorkflowSteps(name, execution, using, retryPolicy)
            execution.propagate(mono { steps.action(input) })
        }
}

/**
 * Шаги одного запуска. Имя связывает вызов с записью в журнале. В шаг можно передать
 * ссылку на функцию или написать короткий блок Kotlin.
 */
class WorkflowSteps internal constructor(
    private val workflow: String,
    /** Контекст текущего запуска с идентификатором запроса или сообщения. */
    val execution: ExecutionContext,
    private val executor: StepExecutor,
    private val retryPolicy: (StepRetry) -> RetryPolicy
) {
    /**
     * Выполняет обычный Kotlin-код и возвращает его результат, включая [Unit] или `null`,
     * если это допускает тип результата. Синхронный шаг работает внутри общего [Mono] сценария.
     * Используйте его для расчёта, проверки данных или сборки DTO. Реактивный ввод-вывод
     * выполняйте через [await] или [complete], а блокирующий вызов переносите на отдельный планировщик.
     *
     * Например, так можно проверить команду и рассчитать цену в сценарии покупки.
     * ```kotlin
     * sync("validate") { validate(command) }
     * val item = await("load-item") { catalog.find(command.sku) }
     * val total = sync("calculate") { calculateTotal(item, command.quantity) }
     * ```
     */
    fun <T> sync(name: String, action: () -> T): T = executor.compute(workflow, name, execution, action)

    /**
     * Ждёт значение от реактивного порта, не занимая поток во время ожидания. Пустой ответ
     * считается ошибкой шага. Если вызов можно безопасно повторить, передайте [retry].
     */
    suspend fun <T : Any> await(name: String, retry: StepRetry? = null, action: () -> Mono<T>): T =
        observed(name, retry) {
            action().switchIfEmpty(Mono.error { StepValueRequired(name) })
        }.awaitSingle()

    /** Возвращает `null`, если порт завершился без значения. Подходит, например, для поиска записи по ключу. */
    suspend fun <T : Any> awaitOrNull(name: String, retry: StepRetry? = null, action: () -> Mono<T>): T? =
        observed(name, retry, action).awaitSingleOrNull()

    /** Ждёт завершения операции без значения, например записи в хранилище или подтверждения доставки. */
    suspend fun complete(name: String, retry: StepRetry? = null, action: () -> Mono<Void>) {
        val block = FlowBlock.effect<Unit>(name, retry?.let(retryPolicy), retry?.effect ?: Effect.NON_IDEMPOTENT) {
            action()
        }
        executor.execute(workflow, block, Unit).awaitSingle()
    }

    private fun <T : Any> observed(name: String, retry: StepRetry?, action: () -> Mono<T>): Mono<T> {
        val block = FlowBlock.mono<Unit, T>(name, retry?.let(retryPolicy), retry?.effect ?: Effect.NON_IDEMPOTENT) {
            action()
        }
        return executor.execute(workflow, block, Unit)
    }
}
