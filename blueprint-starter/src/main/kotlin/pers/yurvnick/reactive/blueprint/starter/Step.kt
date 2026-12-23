package pers.yurvnick.reactive.blueprint.starter

import pers.yurvnick.reactive.blueprint.core.Effect
import pers.yurvnick.reactive.blueprint.core.ExecutionContext
import pers.yurvnick.reactive.blueprint.core.FlowBlock
import pers.yurvnick.reactive.blueprint.core.FlowFailure
import pers.yurvnick.reactive.blueprint.starter.Step.Companion.branch
import pers.yurvnick.reactive.blueprint.starter.Step.Companion.calculate
import pers.yurvnick.reactive.blueprint.starter.Step.Companion.check
import pers.yurvnick.reactive.blueprint.starter.Step.Companion.decide
import pers.yurvnick.reactive.blueprint.starter.Step.Companion.enrich
import pers.yurvnick.reactive.blueprint.starter.Step.Companion.read
import pers.yurvnick.reactive.blueprint.starter.Step.Companion.stream
import pers.yurvnick.reactive.blueprint.starter.Step.Companion.validate
import pers.yurvnick.reactive.blueprint.starter.Step.Companion.write
import reactor.core.publisher.Flux
import reactor.core.publisher.Mono

/**
 * Состояние и метаданные одного запуска [ReactiveChain]. Когда шаг возвращает новый DTO,
 * следующий шаг получает его вместе с контекстом исходного запроса.
 *
 * @property state Состояние операции. Удобно использовать неизменяемый `data class`.
 * @property execution Контекст запроса или сообщения для журнала и адаптеров.
 */
data class StepContext<S : Any>(val state: S, val execution: ExecutionContext)

/**
 * Разрешает повтор шага после временной ошибки. Если собственное правило не задано,
 * библиотека использует классификатор стартера.
 *
 * @property effect Характер операции. Для записи нужна гарантия идемпотентности.
 * @property transient Функция, которая распознаёт временную ошибку этого шага.
 */
class StepRetry private constructor(val effect: Effect, val transient: ((Throwable) -> Boolean)?) {
    /** Создаёт разрешения для операций, которые можно безопасно повторить. */
    companion object {
        /** Разрешает повтор безопасного чтения. */
        fun readOnly(transient: ((Throwable) -> Boolean)? = null): StepRetry =
            StepRetry(Effect.READ_ONLY, transient)

        /** Разрешает повтор записи, если адаптер гарантирует идемпотентность по тому же ключу. */
        fun idempotent(transient: ((Throwable) -> Boolean)? = null): StepRetry =
            StepRetry(Effect.IDEMPOTENT, transient)
    }
}

/**
 * Шаг [ReactiveChain] с именем для журнала и отчёта об ошибке.
 *
 * [validate], [calculate], [enrich] и [decide] описывают работу с DTO. [read] и [write]
 * подключают порты, а [branch] запускает отдельную цепочку по решению предыдущих шагов.
 * [stream] подходит для порта, который возвращает несколько результатов.
 *
 * @property name Имя шага, уникальное внутри цепочки.
 */
sealed class Step<S : Any>(val name: String) {
    /** Определяет, нужен ли шаг с текущим состоянием. При `false` цепочка пропускает его. */
    open fun shouldRun(context: StepContext<S>): Boolean = true

    /** Обычная функция, которая получает общее состояние цепочки и возвращает его следующую версию. */
    abstract class Sync<S : Any>(name: String) : Step<S>(name) {
        /** Возвращает состояние после расчёта или проверки. Шаг выполняется в текущем потоке. */
        abstract fun run(context: StepContext<S>): S
    }

    /**
     * Шаг реактивного чтения или записи, после которого требуется следующее состояние цепочки.
     *
     * @property retry Разрешение на повтор обращения к этому порту.
     */
    abstract class Reactive<S : Any>(name: String, val retry: StepRetry? = null) : Step<S>(name) {
        /** Возвращает [Mono] нового состояния. Завершение без состояния считается ошибкой шага. */
        abstract fun run(context: StepContext<S>): Mono<S>
    }

    /**
     * Действие, которому достаточно успешного завершения. Следующий шаг получает прежнее состояние.
     *
     * @property retry Разрешение на повтор действия.
     */
    abstract class EffectOnly<S : Any>(name: String, val retry: StepRetry? = null) : Step<S>(name) {
        /** Завершается после того, как порт подтвердит результат действия. */
        abstract fun run(context: StepContext<S>): Mono<Void>
    }

    internal class Port<S : Any, V : Any>(
        name: String,
        val retry: StepRetry?,
        val optional: Boolean,
        private val condition: (S) -> Boolean,
        val call: (S) -> Mono<V>,
        val enrich: (S, V?) -> S,
        val recover: ((S, FlowFailure) -> S)?
    ) : Step<S>(name) {
        override fun shouldRun(context: StepContext<S>): Boolean = condition(context.state)
    }

    internal class Stream<S : Any>(
        name: String,
        private val condition: (S) -> Boolean,
        val call: (S) -> Flux<S>
    ) : Step<S>(name) {
        override fun shouldRun(context: StepContext<S>): Boolean = condition(context.state)
    }

    internal class Branch<S : Any>(
        name: String,
        private val condition: (S) -> Boolean,
        val chain: ReactiveChain<S, S>
    ) : Step<S>(name) {
        override fun shouldRun(context: StepContext<S>): Boolean = condition(context.state)
    }

    internal class Embedded<S : Any, I : Any, V : Any>(
        name: String,
        val block: FlowBlock<I, V>,
        val input: (S) -> I,
        val optional: Boolean,
        val recover: ((S, FlowFailure) -> S)?,
        val enrich: (S, V?) -> S
    ) : Step<S>(name)

    /** Создаёт шаги из функций приложения. */
    companion object {
        /** Проверяет DTO обычной функцией. Исключение останавливает цепочку. */
        fun <S : Any> validate(name: String, action: (S) -> Unit): Step<S> = check(name, action)

        /** Рассчитывает значение и добавляет его в DTO. Например, так можно вычислить сумму заказа. */
        fun <S : Any, V> calculate(name: String, calculate: (S) -> V, enrich: (S, V) -> S): Step<S> =
            sync(name) { state -> enrich(state, calculate(state)) }

        /** Добавляет к DTO данные, которые можно вывести из его текущих полей обычной функцией. */
        fun <S : Any> enrich(name: String, action: (S) -> S): Step<S> = sync(name, action)

        /** Записывает в DTO решение, например о подтверждении покупки или ручной проверке. */
        fun <S : Any> decide(name: String, action: (S) -> S): Step<S> = sync(name, action)

        /** Читает обязательное значение из порта и передаёт его в [enrich]. Пустой ответ завершает шаг ошибкой. */
        fun <S : Any, V : Any> read(
            name: String,
            retry: StepRetry? = null,
            whenState: (S) -> Boolean = { true },
            call: (S) -> Mono<V>,
            recover: ((S, FlowFailure) -> S)? = null,
            enrich: (S, V) -> S
        ): Step<S> = mono(name, retry, whenState, call, recover, enrich)

        /** Читает запись, которая может отсутствовать. При пустом ответе [enrich] получает `null`. */
        fun <S : Any, V : Any> readOptional(
            name: String,
            retry: StepRetry? = null,
            whenState: (S) -> Boolean = { true },
            call: (S) -> Mono<V>,
            recover: ((S, FlowFailure) -> S)? = null,
            enrich: (S, V?) -> S
        ): Step<S> = optional(name, retry, whenState, call, recover, enrich)

        /** Записывает через порт и обогащает DTO подтверждённым результатом. Повтор требует идемпотентной записи. */
        fun <S : Any, V : Any> write(
            name: String,
            retry: StepRetry? = null,
            whenState: (S) -> Boolean = { true },
            call: (S) -> Mono<V>,
            recover: ((S, FlowFailure) -> S)? = null,
            enrich: (S, V) -> S
        ): Step<S> {
            require(retry == null || retry.effect == Effect.IDEMPOTENT) {
                "Повтор записи требует идемпотентности"
            }
            return mono(name, retry, whenState, call, recover, enrich)
        }

        /**
         * Выполняет условную запись, у которой отсутствие результата имеет смысл.
         * Например, другой исполнитель уже занял задание. [enrich] получает `null`, если записи нет.
         */
        fun <S : Any, V : Any> writeOptional(
            name: String,
            retry: StepRetry? = null,
            whenState: (S) -> Boolean = { true },
            call: (S) -> Mono<V>,
            recover: ((S, FlowFailure) -> S)? = null,
            enrich: (S, V?) -> S
        ): Step<S> {
            require(retry == null || retry.effect == Effect.IDEMPOTENT) {
                "Повтор записи требует идемпотентности"
            }
            return optional(name, retry, whenState, call, recover, enrich)
        }

        /** Формирует финальный ответ из DTO обычной функцией. `null` даёт пустой результат. */
        fun <S : Any, R : Any> reply(name: String, action: (S) -> R?): FlowBlock<S, R> =
            FlowBlock.sync(name, action)

        /**
         * Подключает готовый паттерн или сервис с обязательным результатом. [input] получает
         * текущий DTO, [enrich] добавляет результат к нему. [recover] может обработать отказ
         * после повторов, которые уже настроены внутри [block].
         */
        fun <S : Any, I : Any, V : Any> use(
            name: String,
            block: FlowBlock<I, V>,
            input: (S) -> I,
            recover: ((S, FlowFailure) -> S)? = null,
            enrich: (S, V) -> S
        ): Step<S> = Embedded(name, block, input, false, recover) { state, value ->
            enrich(state, checkNotNull(value))
        }

        /**
         * Подключает блок, для которого пустой ответ допустим. Например, cache-aside может
         * не найти товар даже в основном источнике. Тогда [enrich] получает `null`.
         */
        fun <S : Any, I : Any, V : Any> useOptional(
            name: String,
            block: FlowBlock<I, V>,
            input: (S) -> I,
            recover: ((S, FlowFailure) -> S)? = null,
            enrich: (S, V?) -> S
        ): Step<S> = Embedded(name, block, input, true, recover, enrich)

        /** Ждёт завершения записи через [Mono] без значения и передаёт тот же DTO дальше. */
        fun <S : Any> writeEffect(
            name: String,
            retry: StepRetry? = null,
            whenState: (S) -> Boolean = { true },
            action: (S) -> Mono<Void>
        ): Step<S> {
            require(retry == null || retry.effect == Effect.IDEMPOTENT) {
                "Повтор записи требует идемпотентности"
            }
            return effect(name, retry, whenState, action)
        }

        /**
         * Запускает [chain] с текущим DTO, если выполнено [whenState]. Дочерняя цепочка
         * наследует Reactor Context и возвращает состояние для следующего шага родителя.
         * При пропуске ветки родитель получает прежний DTO. Пустой результат дочерней
         * цепочки считается ошибкой, поскольку родителю нужно состояние для продолжения.
         *
         * Например, подтверждённая покупка запускает запись заказа и события outbox.
         */
        fun <S : Any> branch(name: String, whenState: (S) -> Boolean, chain: ReactiveChain<S, S>): Step<S> =
            Branch(name, whenState, chain)

        /**
         * Добавляет функцию Kotlin, которая вычисляет и возвращает следующую версию DTO.
         * Для проверок без изменения состояния подходит [check].
         */
        fun <S : Any> sync(name: String, action: (S) -> S): Step<S> =
            syncContext(name) { context -> action(context.state) }

        /** Добавляет проверку на Kotlin. Следующий шаг получает тот же DTO, если проверка прошла. */
        fun <S : Any> check(name: String, action: (S) -> Unit): Step<S> = sync(name) { state ->
            action(state)
            state
        }

        /** Добавляет расчёт или проверку, которым нужны состояние и идентификатор запроса. */
        fun <S : Any> syncContext(name: String, action: (StepContext<S>) -> S): Step<S> =
            object : Sync<S>(name) {
                override fun run(context: StepContext<S>): S = action(context)
            }

        /**
         * Добавляет реактивный вызов, результат которого нужен следующему шагу.
         * Например, шаг может загрузить товар и записать его в DTO.
         */
        fun <S : Any> reactive(
            name: String,
            retry: StepRetry? = null,
            whenState: (S) -> Boolean = { true },
            action: (S) -> Mono<S>
        ): Step<S> = reactiveContext(name, retry, { whenState(it.state) }) { context -> action(context.state) }

        /** Добавляет реактивный вызов, который получает состояние и метаданные запроса. */
        fun <S : Any> reactiveContext(
            name: String,
            retry: StepRetry? = null,
            whenContext: (StepContext<S>) -> Boolean = { true },
            action: (StepContext<S>) -> Mono<S>
        ): Step<S> = object : Reactive<S>(name, retry) {
            override fun shouldRun(context: StepContext<S>): Boolean = whenContext(context)
            override fun run(context: StepContext<S>): Mono<S> = action(context)
        }

        /**
         * Вызывает [call] и передаёт полученное значение в [enrich], чтобы обновить состояние.
         * Пустое завершение считается ошибкой. [recover] может обработать ошибку порта после
         * выполнения разрешённых повторов. [whenState] определяет, требуется ли вызов.
         */
        fun <S : Any, V : Any> mono(
            name: String,
            retry: StepRetry? = null,
            whenState: (S) -> Boolean = { true },
            call: (S) -> Mono<V>,
            recover: ((S, FlowFailure) -> S)? = null,
            enrich: (S, V) -> S
        ): Step<S> = Port(name, retry, false, whenState, call, { state, value ->
            enrich(state, checkNotNull(value))
        }, recover)

        /**
         * Вызывает порт, для которого пустое завершение имеет смысл, например поиск по ключу.
         * В этом случае [enrich] получает `null`. [recover] обрабатывает ошибки только этого
         * вызова после разрешённых повторов.
         */
        fun <S : Any, V : Any> optional(
            name: String,
            retry: StepRetry? = null,
            whenState: (S) -> Boolean = { true },
            call: (S) -> Mono<V>,
            recover: ((S, FlowFailure) -> S)? = null,
            enrich: (S, V?) -> S
        ): Step<S> = Port(name, retry, true, whenState, call, enrich, recover)

        /**
         * Обогащает отдельную копию состояния для каждого элемента [call]. Пустой поток
         * завершает эту ветку. Используйте [ReactiveChain.executeStream] или [ReactiveChain.executeAll],
         * чтобы передать дальше все результаты и поддержать запрос элементов и отмену.
         */
        fun <S : Any, V : Any> stream(
            name: String,
            whenState: (S) -> Boolean = { true },
            call: (S) -> Flux<V>,
            enrich: (S, V) -> S
        ): Step<S> = Stream(name, whenState) { state -> call(state).map { enrich(state, it) } }

        /** Добавляет запись или подтверждение. Следующий шаг получает прежнее состояние. */
        fun <S : Any> effect(
            name: String,
            retry: StepRetry? = null,
            whenState: (S) -> Boolean = { true },
            action: (S) -> Mono<Void>
        ): Step<S> = effectContext(name, retry, { whenState(it.state) }) { context -> action(context.state) }

        /** Добавляет действие, которому нужны состояние и метаданные запроса. */
        fun <S : Any> effectContext(
            name: String,
            retry: StepRetry? = null,
            whenContext: (StepContext<S>) -> Boolean = { true },
            action: (StepContext<S>) -> Mono<Void>
        ): Step<S> = object : EffectOnly<S>(name, retry) {
            override fun shouldRun(context: StepContext<S>): Boolean = whenContext(context)
            override fun run(context: StepContext<S>): Mono<Void> = action(context)
        }
    }
}
