package pers.yurvnick.reactive.blueprint.shop.adapter.http

import pers.yurvnick.reactive.blueprint.core.AsyncTasks
import pers.yurvnick.reactive.blueprint.core.FailureReport
import pers.yurvnick.reactive.blueprint.core.FlowBlock
import pers.yurvnick.reactive.blueprint.core.TaskState
import pers.yurvnick.reactive.blueprint.core.TaskStatus
import pers.yurvnick.reactive.blueprint.core.onlyWhen
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseCommand
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseReply
import pers.yurvnick.reactive.blueprint.shop.dto.TaskWaitContext
import pers.yurvnick.reactive.blueprint.starter.BlueprintPatterns
import pers.yurvnick.reactive.blueprint.starter.ReactiveChain
import pers.yurvnick.reactive.blueprint.starter.Step
import java.time.Duration
import java.util.concurrent.TimeoutException

/**
 * Читает статус, опрашивает открытое задание и после истечения срока запрашивает актуальный
 * статус отдельно. Для неизвестного задания сервис возвращает пустой ответ.
 */
internal fun BlueprintPatterns.purchaseTaskStatusService(
    tasks: AsyncTasks<PurchaseCommand, PurchaseReply>
): ReactiveChain<TaskWaitContext, TaskStatus<PurchaseReply>> {
    val readStatus = tasks.statusBlock("task-status")
    val isTerminal: (TaskStatus<PurchaseReply>) -> Boolean =
        { it.state == TaskState.SUCCEEDED || it.state == TaskState.FAILED }
    val pollStatus = polling(Duration.ofMillis(150), Duration.ofSeconds(2))
        .asBlock("await-terminal-status", readStatus, isTerminal)
    val updateStatus = { context: TaskWaitContext, status: TaskStatus<PurchaseReply>? ->
        context.copy(status = status)
    }

    return service(
        "wait-for-purchase",
        Step.reply("task-status-reply", TaskWaitContext::status),
        FlowBlock.project("read-status", block = readStatus, input = TaskWaitContext::id, enrich = updateStatus),
        FlowBlock.project(
            "poll-status",
            block = pollStatus,
            input = TaskWaitContext::id,
            recover = { context, failure ->
                if (FailureReport.originalCause(failure) !is TimeoutException) throw failure
                context.copy(timedOut = true)
            },
            enrich = updateStatus
        ).onlyWhen { context -> context.status?.let { !isTerminal(it) } == true },
        FlowBlock.project(
            "read-status-after-timeout", block = readStatus, input = TaskWaitContext::id, enrich = updateStatus
        ).onlyWhen(TaskWaitContext::timedOut)
    )
}
