package pers.yurvnick.reactive.blueprint.core

import reactor.core.publisher.Mono
import java.time.Duration

/**
 * Периодически проверяет состояние внешнего задания, пока оно не завершится или не истечёт общий срок.
 * Например, `Polling(interval, deadline).until({ partner.status(jobId) }, JobStatus::isTerminal)`.
 *
 * После чтения ждёт заданный интервал. В общий срок входят чтения, паузы и повторные попытки
 * при временных сбоях. Передаёт первое конечное состояние. Пустой ответ порта или истечение
 * срока приводят к ошибке. Для длительных заданий можно сохранить идентификатор и продолжить опрос позже.
 *
 * @param readRetry Правила повтора отдельного чтения после временного сбоя.
 * @param executor Исполнитель, который записывает чтения и повторы в общий журнал.
 */
class Polling(
    private val interval: Duration,
    private val deadline: Duration,
    private val readRetry: RetryPolicy? = null,
    private val executor: StepExecutor? = null
) {
    private val blocks = executor ?: StepExecutor(observer = {})

    init {
        require(interval > Duration.ZERO && deadline > Duration.ZERO)
    }

    /**
     * Сразу читает состояние, затем повторяет запрос после заданной паузы, пока задание не завершится.
     *
     * @param read Вызов одного запроса состояния.
     * @param terminal Условие, при котором следует закончить опрос.
     * @return Первое конечное состояние или ошибку, если чтение завершилось неудачно,
     *     вернуло пустой ответ либо истёк общий срок.
     */
    fun <T : Any> until(read: () -> Mono<T>, terminal: (T) -> Boolean): Mono<T> {
        val readStatus = FlowBlock.read<Unit, T>("read-status", readRetry) { read() }
        val result = poll(Unit, readStatus, terminalCheck(terminal), blocks)
        return if (executor == null) result.onErrorMap(StepFailure::class.java) { it.original } else result
    }

    /**
     * Встраивает опрос, когда статус можно прочитать напрямую из порта. Правила [readRetry]
     * действуют при каждом чтении. Следующий блок получает первое значение, прошедшее [terminal].
     */
    fun <I : Any, T : Any> asBlock(
        name: String,
        read: (I) -> Mono<T>,
        terminal: (T) -> Boolean
    ): FlowBlock<I, T> =
        pollingBlock(name, FlowBlock.read("read-status", readRetry, read), terminal)

    /**
     * Встраивает опрос с готовым блоком чтения, например [AsyncTasks.statusBlock].
     * Политику повтора задаёт этот блок, поэтому [readRetry] для самого опроса должен отсутствовать.
     * При каждом запросе блок получает тот же вход, а следующее действие ждёт конечного состояния.
     */
    fun <I : Any, T : Any> asBlock(
        name: String,
        read: FlowBlock<I, T>,
        terminal: (T) -> Boolean
    ): FlowBlock<I, T> {
        require(!read.isStreaming) { "Опрос ожидает один результат за чтение" }
        require(readRetry == null) { "Для готового блока чтения настройте повторы в самом блоке" }
        return pollingBlock(name, read, terminal)
    }

    private fun <I : Any, T : Any> pollingBlock(
        name: String,
        read: FlowBlock<I, T>,
        terminal: (T) -> Boolean
    ): FlowBlock<I, T> {
        val checkStatus = terminalCheck(terminal)
        return FlowBlock.composed(name) { _, input -> this@Polling.poll(input, read, checkStatus, this) }
    }

    private fun <T : Any> terminalCheck(terminal: (T) -> Boolean): FlowBlock<T, T> =
        FlowBlock.sync("check-terminal") { status -> status.takeIf(terminal) }

    private fun <I : Any, T : Any> poll(
        input: I,
        read: FlowBlock<I, T>,
        checkStatus: FlowBlock<T, T>,
        using: StepExecutor
    ): Mono<T> {
        val attempts = using.execute("polling", read, input)
            .switchIfEmpty(Mono.error { IllegalStateException("Порт запроса статуса не вернул значение") })
            .repeatWhen { repeats -> repeats.delayElements(interval) }
        return using.append("polling", attempts, checkStatus)
            .next()
            .timeout(deadline)
    }
}
