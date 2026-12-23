package pers.yurvnick.reactive.blueprint.core

import reactor.core.publisher.Mono

/** Порт очереди заданий. Реализация сохраняет задания и позволяет обработчикам продолжить работу после перезапуска. */
interface TaskQueue<C, R> {
    /**
     * Принимает команду и отдаёт идентификатор после сохранения задания. Ошибка означает,
     * что очередь не подтвердила приём.
     */
    fun enqueue(command: C): Mono<String>

    /** Читает последнее состояние задания. Если идентификатор неизвестен, результат пуст. */
    fun status(id: String): Mono<TaskStatus<R>>
}

/** Состояние задания от регистрации до успеха или ошибки. */
enum class TaskState {
    /** Задание принято и ожидает обработчика. */
    PENDING,

    /** Обработчик начал выполнение. */
    RUNNING,

    /** Выполнение успешно завершилось. */
    SUCCEEDED,

    /** Выполнение завершилось ошибкой. */
    FAILED
}

/**
 * Результат запроса состояния задания.
 *
 * @property state Текущее состояние.
 * @property result Результат работы, если он готов.
 * @property failure Отчёт об ошибке задания. Клиент может получить его после ответа HTTP 202.
 */
data class TaskStatus<R>(val state: TaskState, val result: R? = null, val failure: FailureReport? = null)

/**
 * Подтверждение приёма задания для ответа HTTP 202.
 *
 * @property id Идентификатор принятого задания.
 * @property statusUrl Адрес для проверки состояния. Его можно передать в заголовке `Location`.
 */
data class TaskAccepted(val id: String, val statusUrl: String)

/**
 * Позволяет сразу подтвердить приём команды, результат которой будет готов позже.
 *
 * Например, обработчик запроса на отчёт вызывает `tasks.submit(command)` и отвечает HTTP 202
 * со ссылкой на статус. [TaskQueue.enqueue] возвращает идентификатор после записи, а [status]
 * по нему читает состояние. За выполнение, повторы и восстановление отвечают очередь и её обработчики.
 */
class AsyncTasks<C, R>(
    queue: TaskQueue<C, R>,
    private val executor: StepExecutor?,
    statusRetry: RetryPolicy? = null,
    statusUrl: (String) -> String
) {
    /** Собирает регистрацию и чтение статуса. Ошибки порта передаются вызывающему коду напрямую. */
    constructor(queue: TaskQueue<C, R>, statusUrl: (String) -> String) :
            this(queue, null, statusUrl = statusUrl)

    private data class Submission<C>(val command: C)

    private val blocks = executor ?: StepExecutor(observer = {})
    private val enqueue = FlowBlock.write<Submission<C>, String>("enqueue") { queue.enqueue(it.command) }
    private val acceptance = FlowBlock.sync<String, TaskAccepted>("accept") { TaskAccepted(it, statusUrl(it)) }
    private val readStatus = FlowBlock.read("status", statusRetry, queue::status)

    /**
     * При подписке передаёт команду очереди и формирует подтверждение после получения идентификатора.
     * Если очередь завершилась без идентификатора, возвращает ошибку.
     */
    fun submit(command: C): Mono<TaskAccepted> = preserveStandaloneFailure(submit(command, blocks))

    /** Читает текущее состояние задания. Для неизвестного идентификатора возвращает пустой [Mono]. */
    fun status(id: String): Mono<TaskStatus<R>> =
        preserveStandaloneFailure(blocks.execute("async-task", readStatus, id))

    /**
     * Встраивает постановку задания в цепочку. [command] извлекает команду из её входа,
     * а следующий блок получает подтверждение после записи задания в очередь.
     */
    fun <I : Any> asBlock(name: String, command: (I) -> C): FlowBlock<I, TaskAccepted> =
        FlowBlock.composed(name) { _, input -> this@AsyncTasks.submit(command(input), this) }

    /**
     * Встраивает чтение состояния задания по идентификатору. Подходит для отдельного
     * запроса статуса или повторного вызова внутри [Polling]. Неизвестный идентификатор
     * даёт пустой результат.
     */
    fun statusBlock(name: String): FlowBlock<String, TaskStatus<R>> =
        FlowBlock.composed(name) { _, id -> execute("async-task", readStatus, id) }

    private fun submit(command: C, using: StepExecutor): Mono<TaskAccepted> {
        val receipt = using.execute("async-task", enqueue, Submission(command))
            .switchIfEmpty(Mono.error { IllegalStateException("Очередь должна вернуть идентификатор принятой задачи") })
        return using.append("async-task", receipt, acceptance)
    }

    private fun <T : Any> preserveStandaloneFailure(result: Mono<T>): Mono<T> =
        if (executor == null) result.onErrorMap(StepFailure::class.java) { it.original } else result
}

/** Встраивает постановку задания, если вход блока уже является командой. */
fun <C : Any, R> AsyncTasks<C, R>.asBlock(name: String): FlowBlock<C, TaskAccepted> =
    asBlock(name) { it }
