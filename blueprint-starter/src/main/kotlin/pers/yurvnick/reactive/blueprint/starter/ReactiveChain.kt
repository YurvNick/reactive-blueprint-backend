package pers.yurvnick.reactive.blueprint.starter

import pers.yurvnick.reactive.blueprint.core.CodedFailure
import pers.yurvnick.reactive.blueprint.core.Effect
import pers.yurvnick.reactive.blueprint.core.ExecutionContext
import pers.yurvnick.reactive.blueprint.core.FlowBlock
import pers.yurvnick.reactive.blueprint.core.FlowFailure
import pers.yurvnick.reactive.blueprint.core.RetryPolicy
import pers.yurvnick.reactive.blueprint.core.StepExecutor
import pers.yurvnick.reactive.blueprint.core.onlyWhen
import reactor.core.publisher.Flux
import reactor.core.publisher.Mono
import java.util.UUID

/**
 * Реактивный сервис, собранный из [FlowBlock]. Каждый блок получает текущий DTO и может
 * обогатить его. [StepExecutor] выполняет Kotlin-функции в операторах Reactor и передаёт
 * сигналы реактивных портов. Блок результата запускается после завершения предыдущих блоков.
 */
class ReactiveChain<S : Any, R : Any> private constructor(
    private val name: String,
    private val executor: StepExecutor,
    private val hasStream: Boolean,
    private val mono: StepExecutor.(S, ExecutionContext) -> Mono<R>,
    private val flux: StepExecutor.(S, ExecutionContext) -> Flux<R>
) {
    /**
     * Запускает одиночную цепочку при подписке. Для шагов [Step.stream] используйте [executeStream].
     *
     * @param initial Начальное состояние. Предпочтителен неизменяемый DTO.
     * @param correlationId Явный идентификатор запроса или сообщения. Если он не задан,
     * библиотека берёт его из Reactor Context или создаёт новый.
     * @return Ответ финального шага. Если финальный шаг возвращает `null`, источник завершается без значения.
     */
    fun execute(initial: S, correlationId: String? = null): Mono<R> = execute(executor, initial, correlationId)

    /**
     * Запускает цепочку для одного входного состояния и передаёт все результаты потоковых шагов.
     * Для каждого прошедшего состояния финальный шаг выполняется отдельно. Отмена и запрос
     * элементов продолжают действовать внутри активного шага.
     */
    fun executeStream(initial: S, correlationId: String? = null): Flux<R> =
        executor.flowStream(name) { stream(initial, correlationId) }

    /**
     * Обрабатывает состояния из [inputs] по порядку, без параллельного запуска следующих входов.
     * Если явный [correlationId] не задан и в Reactor Context его тоже нет, каждое состояние
     * получает собственный идентификатор.
     */
    fun executeAll(inputs: Flux<S>, correlationId: String? = null): Flux<R> =
        executor.flowStream(name) { inputs.concatMap { stream(it, correlationId) } }

    /**
     * Вставляет сервис в другую цепочку или паттерн как именованный блок. Вложенный сервис
     * использует исполнитель и корреляцию родителя. Потоковый сервис выдаёт все результаты.
     */
    fun asBlock(name: String): FlowBlock<S, R> =
        if (hasStream) FlowBlock.composedStream(name) { _, input ->
            flowStream(this@ReactiveChain.name) { this@ReactiveChain.stream(input, null, this) }
        } else FlowBlock.composed(name) { _, input ->
            this@ReactiveChain.execute(this, input, null)
        }

    private fun execute(using: StepExecutor, initial: S, correlationId: String?): Mono<R> =
        using.flowWithContext(name) { inherited ->
            if (hasStream) throw StreamChainRequiresFlux()
            val execution = execution(correlationId, inherited)
            execution.propagate(using.mono(initial, execution))
        }

    private fun stream(initial: S, correlationId: String?, using: StepExecutor = executor): Flux<R> =
        Flux.deferContextual { context ->
            val execution = execution(correlationId, ExecutionContext.current(context))
            execution.propagate(using.flux(initial, execution))
        }

    private fun execution(correlationId: String?, inherited: ExecutionContext?): ExecutionContext =
        correlationId?.let(::ExecutionContext) ?: inherited ?: ExecutionContext(UUID.randomUUID().toString())

    internal companion object {
        fun <S : Any, R : Any> fromSteps(
            name: String,
            steps: List<Step<S>>,
            result: FlowBlock<S, R>,
            executor: StepExecutor,
            retryPolicy: (StepRetry) -> RetryPolicy
        ): ReactiveChain<S, R> = assemble(
            name, steps.map { compile(it, retryPolicy) }, result, executor, ::StepContext, StepContext<S>::state
        )

        fun <S : Any, R : Any> fromBlocks(
            name: String,
            blocks: List<FlowBlock<S, S>>,
            result: FlowBlock<S, R>,
            executor: StepExecutor
        ): ReactiveChain<S, R> = assemble(name, blocks, result, executor, { state, _ -> state }, { it })

        private fun <S : Any, T : Any, R : Any> assemble(
            name: String,
            blocks: List<FlowBlock<T, T>>,
            result: FlowBlock<S, R>,
            executor: StepExecutor,
            initial: (S, ExecutionContext) -> T,
            state: (T) -> S
        ): ReactiveChain<S, R> {
            require(name.isNotBlank()) { "Имя цепочки не может быть пустым" }
            val names = blocks.map { it.name } + result.name
            require(names.all(String::isNotBlank) && names.toSet().size == names.size) {
                "Имена шагов и финального ответа должны быть непустыми и уникальными"
            }
            return ReactiveChain(
                name, executor, result.isStreaming || blocks.any { it.isStreaming },
                mono = { input, execution ->
                    val states = blocks.fold(Mono.just(initial(input, execution))) { upstream, block ->
                        append(name, upstream, block)
                    }
                    append(name, states.map(state), result)
                },
                flux = { input, execution ->
                    val states = blocks.fold(Flux.just(initial(input, execution))) { upstream, block ->
                        append(name, upstream, block)
                    }
                    append(name, states.map(state), result)
                }
            )
        }

        private fun <S : Any> compile(
            step: Step<S>,
            retryPolicy: (StepRetry) -> RetryPolicy
        ): FlowBlock<StepContext<S>, StepContext<S>> {
            val block: FlowBlock<StepContext<S>, StepContext<S>> = when (step) {
                is Step.Sync -> FlowBlock.sync(step.name) { context -> context.copy(state = step.run(context)) }
                is Step.Reactive -> FlowBlock.mono(step.name, step.retry?.let(retryPolicy), step.retry.effect()) { context ->
                    step.run(context).switchIfEmpty(Mono.error { StepValueRequired(step.name) })
                        .map { context.copy(state = it) }
                }
                is Step.Port<S, *> -> port(step, retryPolicy)
                is Step.EffectOnly -> FlowBlock.effect(step.name, step.retry?.let(retryPolicy), step.retry.effect(), step::run)
                is Step.Stream -> FlowBlock.stream(step.name) { context ->
                    step.call(context.state).map { context.copy(state = it) }
                }
                is Step.Branch -> FlowBlock.composed(step.name) { _, context ->
                    step.chain.execute(this, context.state, null)
                        .switchIfEmpty(Mono.error { StepValueRequired(step.name) })
                        .map { context.copy(state = it) }
                }
                is Step.Embedded<S, *, *> -> return embedded(step)
            }
            return block.onlyWhen(step::shouldRun)
        }

        private fun <S : Any, V : Any> port(
            step: Step.Port<S, V>,
            retryPolicy: (StepRetry) -> RetryPolicy
        ): FlowBlock<StepContext<S>, StepContext<S>> = FlowBlock.project(
            step.name, step.retry?.let(retryPolicy), step.retry.effect(),
            call = { context ->
                val source = step.call(context.state)
                if (step.optional) source else source.switchIfEmpty(Mono.error { StepValueRequired(step.name) })
            },
            recover = recoverContext(step.recover)
        ) { context, value -> context.copy(state = step.enrich(context.state, value)) }

        private fun <S : Any, I : Any, V : Any> embedded(
            step: Step.Embedded<S, I, V>
        ): FlowBlock<StepContext<S>, StepContext<S>> = FlowBlock.project(
            step.name,
            block = step.block,
            input = { context -> step.input(context.state) },
            emptyFailure = if (step.optional) null else { { StepValueRequired(step.name) } },
            recover = recoverContext(step.recover)
        ) { context, value -> context.copy(state = step.enrich(context.state, value)) }

        private fun <S : Any> recoverContext(
            recover: ((S, FlowFailure) -> S)?
        ): ((StepContext<S>, FlowFailure) -> StepContext<S>)? =
            recover?.let { action -> { context, failure -> context.copy(state = action(context.state, failure)) } }

        private fun StepRetry?.effect(): Effect = this?.effect ?: Effect.NON_IDEMPOTENT
    }
}

internal class StepValueRequired(name: String) :
    IllegalStateException("Шаг «$name» не вернул значение"), CodedFailure {
    override val code = "STEP_RESULT_REQUIRED"
}

private class StreamChainRequiresFlux :
    IllegalStateException("Запустите цепочку с потоковым шагом через executeStream или executeAll"), CodedFailure {
    override val code = "CHAIN_STREAM_REQUIRED"
}
