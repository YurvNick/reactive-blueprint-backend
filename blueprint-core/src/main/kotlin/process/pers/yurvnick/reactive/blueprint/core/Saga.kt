package pers.yurvnick.reactive.blueprint.core

import reactor.core.publisher.Flux
import reactor.core.publisher.Mono

/**
 * Действие саги и способ отменить его после подтверждённого успеха.
 *
 * @property id Имя шага для журнала и отчёта об ошибке.
 * @property apply Действие, которое получает текущее состояние и возвращает новое.
 * @property compensate Функция отмены, если действие требует компенсации. Получает состояние после успешного шага.
 * @property applyRetry Правила повтора чтения или идемпотентной записи.
 * @property compensationRetry Правила повтора идемпотентной отмены.
 */
data class SagaAction<S : Any>(
    val id: String,
    val apply: (S) -> Mono<S>,
    val compensate: ((S) -> Mono<Void>)? = null,
    val applyRetry: RetryPolicy? = null,
    val compensationRetry: RetryPolicy? = null
) {
    init {
        require(compensate != null || compensationRetry == null) {
            "Повтор компенсации требует определения компенсирующего действия"
        }
    }
}

/** Отказ, при котором вызывающий точно знает, что шаг не изменил состояние. Можно отменить предыдущие действия. */
class SagaRejected(override val code: String) : RuntimeException(code), CodedFailure

/**
 * Блок саги и парная компенсация. Для резерва или списания, после которых состояние
 * не меняется, используйте [FlowBlock.effect], чтобы продолжить цепочку по завершению порта.
 *
 * @property apply Блок возвращает одно состояние после успешного выполнения действия.
 * @property compensate Блок отмены. Получает состояние после успеха [apply]. Пропущенный
 *     по условию блок не регистрирует компенсацию.
 */
data class SagaStep<S : Any>(val apply: FlowBlock<S, S>, val compensate: FlowBlock<S, S>? = null) {
    init {
        require(!apply.isStreaming && compensate?.isStreaming != true) {
            "Блоки саги должны обрабатывать одно состояние"
        }
    }
}

/**
 * Выполняет связанные действия по очереди. Если одно из них подтвердило отказ, отменяет
 * выполненные действия в обратном порядке.
 *
 * Например, оформление заказа резервирует товар и пробует списать оплату. Подтверждённый отказ
 * оплаты обозначается [SagaRejected], после чего сага снимает резерв. Сбои при отмене сохраняются
 * в отчёте. Если после допустимых повторов результат записи неизвестен, сага сообщает
 * `RECONCILIATION_REQUIRED`, чтобы приложение могло сначала проверить состояние.
 *
 * Блоки действия и компенсации готовятся при сборке саги. Снимки состояния для компенсаций
 * живут в пределах подписки. Для восстановления
 * после перезапуска сохраняйте ход саги и ключи идемпотентности действий и компенсаций.
 */
class Saga<S : Any> private constructor(
    private val name: String,
    private val steps: StepExecutor,
    private val blocks: List<SagaStep<S>>,
    private val checkBlockResults: Boolean
) {
    /** Собирает исполняемые блоки из портов действия и компенсации. */
    constructor(name: String, actions: List<SagaAction<S>>, steps: StepExecutor) : this(
        name,
        steps,
        actions.map { action ->
            val apply = FlowBlock.write<S, S>(action.id, action.applyRetry) { state ->
                action.apply(state).switchIfEmpty(Mono.error { IllegalStateException("Шаг саги не вернул состояние") })
            }
            val undo = action.compensate?.let { compensate ->
                FlowBlock.effect("undo-${action.id}", action.compensationRetry, compensate)
            }
            SagaStep(apply, undo)
        },
        checkBlockResults = false
    )

    private data class Undo<S : Any>(val state: S, val block: FlowBlock<S, S>)

    /** Собирает сагу из тех же блоков, которые используются в цепочках приложения. */
    companion object {
        /** Сохраняет порядок шагов. Снимки для компенсаций создаются при запуске. */
        fun <S : Any> fromBlocks(name: String, blocks: List<SagaStep<S>>, steps: StepExecutor): Saga<S> =
            Saga(name, steps, blocks.toList(), checkBlockResults = true)
    }

    /**
     * Запускает действия в заданном порядке. При подтверждённом отказе запускает отмену выполненных
     * шагов и передаёт исключение со сведениями об отказе и отмене.
     */
    fun run(input: S): Mono<S> = run(input, steps)

    /**
     * Встраивает сагу в другую цепочку. Действия и компенсации используют её исполнитель.
     * Следующий блок получает итоговое состояние после успешного выполнения всех действий.
     */
    fun asBlock(name: String): FlowBlock<S, S> =
        FlowBlock.composed(name) { _, input -> this@Saga.run(input, this) }

    private fun run(input: S, executor: StepExecutor): Mono<S> = executor.flow(name) {
        val completed = mutableListOf<Undo<S>>()
        blocks.fold(Mono.just(input)) { chain, action ->
            val apply = action.compensate?.let { undo ->
                action.apply.afterExecution { updated -> completed += Undo(updated, undo) }
            } ?: action.apply
            val result = executor.append(name, chain, apply)
            // Блоки, собранные из SagaAction, проверяют пустой ответ внутри повтора порта.
            if (!checkBlockResults) result else result.switchIfEmpty(Mono.error {
                IllegalStateException("Шаг саги не вернул состояние").toFlowFailure(apply.name)
                    .at("step", apply.name, "STEP_FAILED")
            })
        }.onErrorResume(FlowFailure::class.java) { failure ->
            if (failure.cause is SagaRejected) compensate(completed.asReversed(), failure, executor)
            else Mono.error(failure.at("saga", name, "RECONCILIATION_REQUIRED"))
        }
    }

    /**
     * Отменяет действия в обратном порядке. Собирает ошибки отмены, чтобы сбой одной компенсации
     * не остановил остальные.
     */
    private fun compensate(undo: List<Undo<S>>, failure: FlowFailure, executor: StepExecutor): Mono<S> =
        Flux.fromIterable(undo).concatMap { item ->
            executor.execute(name, item.block, item.state)
                .thenReturn(emptyList<ErrorFrame>())
                .onErrorResume(FlowFailure::class.java) { Mono.just(it.frames) }
        }.collectList().map { attempts ->
            val extra = attempts.flatten()
            val code = if (extra.isEmpty()) "COMPENSATED" else "COMPENSATION_INCOMPLETE"
            throw FlowFailure(failure.frames + extra + ErrorFrame("saga", name, code), failure.cause ?: failure)
        }
}
