package pers.yurvnick.reactive.blueprint.core

import reactor.core.publisher.Flux
import reactor.core.publisher.Mono

/** Итог обработки одной операции. Остальные операции могут завершиться со своим результатом. */
sealed interface Outcome<out T> {
    /** Идентификатор исходной строки или операции. */
    val operation: String

    /**
     * Операция завершилась успешно.
     *
     * @property operation Идентификатор операции.
     * @property value Полученное значение.
     */
    data class Accepted<T>(override val operation: String, val value: T) : Outcome<T>

    /**
     * Операция завершилась ошибкой или без обязательного результата.
     *
     * @property operation Идентификатор операции.
     * @property frames Отметки, по которым можно найти причину.
     */
    data class Rejected(override val operation: String, val frames: List<ErrorFrame>) : Outcome<Nothing>
}

/**
 * Независимая операция для запуска при подписке.
 *
 * @property id Идентификатор строки или операции в отчёте.
 * @property invoke Вызов, который возвращает [Mono] для одной операции.
 */
data class Operation<T : Any>(val id: String, val invoke: () -> Mono<T>)

/**
 * Собирает итог каждой из независимых операций и сохраняет их исходный порядок.
 *
 * Например, при импорте заказов передайте по [Operation] на запись и укажите `concurrency = 4`.
 * Записи обрабатываются параллельно. Сбой одной даёт [Outcome.Rejected], а остальные продолжают
 * обработку. Завершение без обязательного результата получает код `VALUE_REQUIRED`.
 * [collect] держит весь отчёт в памяти, поэтому подходит для пакетов ограниченного размера.
 * Для преобразования загруженного списка достаточно Kotlin `map`.
 */
class IndependentResults(private val steps: StepExecutor) {
    /**
     * Запускает не более [concurrency] операций одновременно и возвращает их результаты в исходном порядке.
     *
     * @param flow Имя цепочки в журнале.
     * @param operations Независимые операции из одного пакета.
     * @param concurrency Положительный предел числа одновременных операций.
     * @return Список результатов. Для пустого набора он будет пустым.
     */
    fun <T : Any> collect(
        flow: String,
        operations: Iterable<Operation<T>>,
        concurrency: Int
    ): Mono<List<Outcome<T>>> {
        checkConcurrency(concurrency)
        return collect(flow, operations, concurrency, steps)
    }

    /**
     * Встраивает готовый пакет операций в цепочку. Блок возвращает все результаты
     * в порядке входного пакета, в том числе отказы отдельных операций.
     */
    fun <T : Any> asBlock(name: String, concurrency: Int): FlowBlock<Iterable<Operation<T>>, List<Outcome<T>>> {
        checkConcurrency(concurrency)
        return FlowBlock.composed(name) { _, operations -> collect(name, operations, concurrency, this) }
    }

    /**
     * Встраивает обработку пакета однотипных входов. [idFor] задаёт идентификатор строки
     * в итоговом отчёте. [operation] возвращает один результат на вход и может быть
     * готовым сервисом из нескольких блоков. Общий исполнитель запускает до [concurrency]
     * строк одновременно.
     */
    fun <I : Any, T : Any> asBlock(
        name: String,
        concurrency: Int,
        idFor: (I) -> String,
        operation: FlowBlock<I, T>
    ): FlowBlock<Iterable<I>, List<Outcome<T>>> {
        checkConcurrency(concurrency)
        require(!operation.isStreaming) { "Операция пакета должна возвращать не более одного результата" }
        return FlowBlock.composed(name) { _, inputs ->
            collect(inputs, concurrency, idFor) { input, _ -> execute(name, operation, input) }
        }
    }

    private fun checkConcurrency(concurrency: Int) {
        require(concurrency > 0) { "Число одновременных операций должно быть положительным" }
    }

    private fun <T : Any> collect(
        flow: String,
        operations: Iterable<Operation<T>>,
        concurrency: Int,
        executor: StepExecutor
    ): Mono<List<Outcome<T>>> = collect(operations, concurrency, Operation<T>::id) { operation, id ->
        val block = FlowBlock.mono<Operation<T>, T>(id) { it.invoke() }
        executor.execute(flow, block, operation)
    }

    private fun <I : Any, T : Any> collect(
        inputs: Iterable<I>,
        concurrency: Int,
        idFor: (I) -> String,
        execute: (I, String) -> Mono<T>
    ): Mono<List<Outcome<T>>> = Flux.fromIterable(inputs)
        .flatMapSequential({ input ->
            val id = idFor(input)
            execute(input, id)
                .map<Outcome<T>> { Outcome.Accepted(id, it) }
                .defaultIfEmpty(Outcome.Rejected(id, listOf(ErrorFrame("step", id, "VALUE_REQUIRED"))))
                .onErrorResume(FlowFailure::class.java) { Mono.just(Outcome.Rejected(id, it.frames)) }
        }, concurrency)
        .collectList()
}
