package pers.yurvnick.reactive.blueprint.core

import reactor.core.publisher.Flux
import reactor.core.publisher.Mono

/**
 * Именованная операция над типизированным входом. Один блок можно использовать в разных
 * цепочках и запускать с разными данными. Фабрики описывают работу, а [StepExecutor]
 * выполняет её при подписке и отвечает за повторы, сигналы и диагностику.
 *
 * @property name Имя операции для журнала и диагностических отметок.
 */
class FlowBlock<I : Any, O : Any> internal constructor(
    val name: String,
    internal val operation: Operation<I, O>,
    internal val skip: ((I) -> O?)? = null
) {
    /** Указывает, что один вход может дать несколько результатов и требует выполнения через `Flux`. */
    val isStreaming: Boolean get() = operation is StreamCall

    internal sealed interface Operation<I, O>
    internal class KotlinCall<I, O>(val call: (I) -> O?) : Operation<I, O>
    internal class MonoCall<I : Any, O : Any>(
        val run: (StepExecutor, String, I) -> Mono<O>
    ) : Operation<I, O>

    internal class StreamCall<I : Any, O : Any>(
        val run: (StepExecutor, String, I) -> Flux<O>
    ) : Operation<I, O>

    /**
     * Выбирает вход блока из состояния внешней цепочки. Каждый полученный результат передаётся
     * в [enrich] вместе с исходным состоянием. У потокового блока сохраняются все элементы,
     * а обычная Kotlin-функция по-прежнему выполняется без отдельной подписки.
     */
    fun <S : Any, R : Any> inState(
        name: String,
        input: (S) -> I,
        enrich: (S, O) -> R
    ): FlowBlock<S, R> = when (val call = operation) {
        is KotlinCall -> sync(name) { state ->
            val value = input(state)
            (skip?.invoke(value) ?: call.call(value))?.let { enrich(state, it) }
        }

        is MonoCall -> composed(name) { flow, state ->
            execute(flow, this@FlowBlock, input(state)).map { enrich(state, it) }
        }

        is StreamCall -> composedStream(name) { flow, state ->
            executeStream(flow, this@FlowBlock, input(state)).map { enrich(state, it) }
        }
    }

    /** Преобразует вход для вложенного блока, сохраняя его тип результата. */
    fun <S : Any> mapInput(name: String, input: (S) -> I): FlowBlock<S, O> =
        inState(name, input) { _, output -> output }

    /** Создаёт блоки из функций приложения и портов. */
    companion object {
        /**
         * Добавляет обычную функцию для валидации, расчёта или построения ответа.
         * `null` завершает обработку этого входа без значения.
         */
        fun <I : Any, O : Any> sync(name: String, call: (I) -> O?): FlowBlock<I, O> =
            FlowBlock(name, KotlinCall(call))

        /** Читает значение из порта. Пустое завершение передаётся дальше как есть. */
        fun <I : Any, O : Any> read(name: String, retry: RetryPolicy? = null, call: (I) -> Mono<O>): FlowBlock<I, O> =
            mono(name, retry, Effect.READ_ONLY, call)

        /** Записывает через порт и возвращает его результат. Повтор требует идемпотентной записи. */
        fun <I : Any, O : Any> write(name: String, retry: RetryPolicy? = null, call: (I) -> Mono<O>): FlowBlock<I, O> =
            mono(name, retry, Effect.IDEMPOTENT, call)

        /** Вызывает реактивную операцию. Для повторов укажите гарантию, которую даёт порт. */
        fun <I : Any, O : Any> mono(
            name: String,
            retry: RetryPolicy? = null,
            effect: Effect = Effect.NON_IDEMPOTENT,
            call: (I) -> Mono<O>
        ): FlowBlock<I, O> = FlowBlock(name, MonoCall { executor, flow, input ->
            if (retry == null) executor.run(flow, name) { call(input) }
            else retry.step(executor, flow, name, effect) { call(input) }
        })

        /**
         * Вызывает порт и обновляет состояние по его ответу. При пустом ответе [enrich] получает `null`.
         * [recover] может обработать сбой порта после последних повторов. Преобразования Kotlin
         * выполняются один раз и могут использовать исходный вход.
         */
        fun <I : Any, V : Any, O : Any> project(
            name: String,
            retry: RetryPolicy? = null,
            effect: Effect = Effect.NON_IDEMPOTENT,
            call: (I) -> Mono<V>,
            recover: ((I, FlowFailure) -> O)? = null,
            enrich: (I, V?) -> O
        ): FlowBlock<I, O> = projectUsing(name, retry, effect, { _, input -> call(input) }, recover, enrich)

        /**
         * Подключает готовый блок с одним результатом и обогащает исходное состояние.
         * При пустом результате [enrich] получает `null`, если не задана [emptyFailure].
         * [recover] обрабатывает отказ вложенного блока после его повторов. Сбой обогащения
         * передаётся наружу. Настройки повторов остаются внутри [block].
         */
        fun <S : Any, I : Any, V : Any, R : Any> project(
            name: String,
            block: FlowBlock<I, V>,
            input: (S) -> I,
            emptyFailure: (() -> Throwable)? = null,
            recover: ((S, FlowFailure) -> R)? = null,
            enrich: (S, V?) -> R
        ): FlowBlock<S, R> {
            require(!block.isStreaming) { "Для обогащения состояния требуется блок с одним результатом" }
            return projectUsing(
                name, null, Effect.NON_IDEMPOTENT,
                call = { flow, state ->
                    val result = execute(flow, block, input(state))
                    if (emptyFailure == null) result else result.switchIfEmpty(Mono.error { emptyFailure() })
                },
                recover, enrich
            )
        }

        private fun <I : Any, V : Any, O : Any> projectUsing(
            name: String,
            retry: RetryPolicy?,
            effect: Effect,
            call: StepExecutor.(String, I) -> Mono<V>,
            recover: ((I, FlowFailure) -> O)?,
            enrich: (I, V?) -> O
        ): FlowBlock<I, O> = FlowBlock(name, MonoCall { executor, flow, input ->
            val onFailure = recover?.let { action -> { failure: FlowFailure -> action(input, failure) } }
            val invoke = { executor.call(flow, input) }
            if (retry == null) executor.project(flow, name, invoke, onFailure) { enrich(input, it) }
            else retry.project(executor, flow, name, effect, invoke, onFailure) { enrich(input, it) }
        })

        /** Ждёт успешного завершения действия и возвращает прежний вход. Повтор требует идемпотентности. */
        fun <I : Any> effect(name: String, retry: RetryPolicy? = null, call: (I) -> Mono<Void>): FlowBlock<I, I> =
            effect(name, retry, Effect.IDEMPOTENT, call)

        /** Позволяет указать гарантию для операции, результатом которой служит сигнал завершения. */
        fun <I : Any> effect(
            name: String,
            retry: RetryPolicy?,
            guarantee: Effect,
            call: (I) -> Mono<Void>
        ): FlowBlock<I, I> = FlowBlock(name, MonoCall { executor, flow, input ->
            val completion = if (retry == null) executor.effect(flow, name) { call(input) }
            else retry.effect(executor, flow, name, guarantee) { call(input) }
            completion.thenReturn(input)
        })

        /** Передаёт каждый элемент порта дальше с учётом спроса подписчика и отмены. */
        fun <I : Any, O : Any> stream(name: String, call: (I) -> Flux<O>): FlowBlock<I, O> =
            composedStream(name) { _, input -> call(input) }

        /**
         * Вставляет готовый сервис или паттерн как блок с одним результатом.
         * Вложенные блоки запускаются тем же исполнителем, который получил внешний блок.
         */
        fun <I : Any, O : Any> composed(
            name: String,
            call: StepExecutor.(flow: String, input: I) -> Mono<O>
        ): FlowBlock<I, O> = FlowBlock(name, MonoCall { executor, flow, input ->
            executor.run(flow, name) { executor.call(flow, input) }
        })

        /** Вставляет потоковый паттерн. Вложенный поток сохраняет спрос подписчика и отмену. */
        fun <I : Any, O : Any> composedStream(
            name: String,
            call: StepExecutor.(flow: String, input: I) -> Flux<O>
        ): FlowBlock<I, O> = FlowBlock(name, StreamCall { executor, flow, input ->
            executor.stream(flow, name) { executor.call(flow, input) }
        })
    }
}

/**
 * Выполняет блок только при подходящем состоянии. При пропуске следующий блок получит
 * прежнее состояние, а операция порта и её повторы не начнутся.
 */
fun <S : Any> FlowBlock<S, S>.onlyWhen(predicate: (S) -> Boolean): FlowBlock<S, S> =
    FlowBlock(name, operation) { state -> skip?.invoke(state) ?: state.takeUnless(predicate) }

/** Наблюдает результат выполненного блока. Пропущенный блок сохраняет состояние без вызова [action]. */
internal fun <I : Any, O : Any> FlowBlock<I, O>.afterExecution(action: (O) -> Unit): FlowBlock<I, O> {
    val observed = when (val call = operation) {
        is FlowBlock.KotlinCall -> FlowBlock.KotlinCall<I, O> { input -> call.call(input)?.also(action) }
        is FlowBlock.MonoCall -> FlowBlock.MonoCall<I, O> { executor, flow, input ->
            call.run(executor, flow, input).doOnNext(action)
        }

        is FlowBlock.StreamCall -> FlowBlock.StreamCall<I, O> { executor, flow, input ->
            call.run(executor, flow, input).doOnNext(action)
        }
    }
    return FlowBlock(name, observed, skip)
}
