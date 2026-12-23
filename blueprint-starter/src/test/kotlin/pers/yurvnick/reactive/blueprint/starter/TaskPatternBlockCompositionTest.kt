package pers.yurvnick.reactive.blueprint.starter

import pers.yurvnick.reactive.blueprint.core.FlowBlock
import pers.yurvnick.reactive.blueprint.core.RepairResult
import pers.yurvnick.reactive.blueprint.core.StepExecutor
import pers.yurvnick.reactive.blueprint.core.StepLog
import pers.yurvnick.reactive.blueprint.core.TaskAccepted
import pers.yurvnick.reactive.blueprint.core.TaskQueue
import pers.yurvnick.reactive.blueprint.core.TaskState
import pers.yurvnick.reactive.blueprint.core.TaskStatus
import pers.yurvnick.reactive.blueprint.core.Versioned
import pers.yurvnick.reactive.blueprint.core.asBlock
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import reactor.core.publisher.Mono
import reactor.test.StepVerifier
import java.time.Duration

class TaskPatternBlockCompositionTest {
    @Test
    fun `блок опроса читает статус вложенного задания и запускает сверку после успеха`() {
        val calls = mutableListOf<String>()
        val recipeLogs = mutableListOf<StepLog>()
        val serviceLogs = mutableListOf<StepLog>()
        val recipe = patterns(recipeLogs)
        val tasks = recipe.asyncTasks(object : TaskQueue<String, String> {
            private var reads = 0

            override fun enqueue(command: String): Mono<String> {
                calls += "enqueue:$command"
                return Mono.just("task-1")
            }

            override fun status(id: String): Mono<TaskStatus<String>> {
                calls += "status:$id"
                return Mono.just(if (++reads == 1) TaskStatus(TaskState.RUNNING)
                    else TaskStatus(TaskState.SUCCEEDED, result = "order-1"))
            }
        }) { "/tasks/$it" }
        val polling = recipe.polling(Duration.ofSeconds(1), Duration.ofSeconds(5))
            .asBlock("wait-for-task", tasks.statusBlock("read-task-status")) { status ->
                status.state == TaskState.SUCCEEDED
            }
        val reconciliation = recipe.reconciliation(
            authoritative = { key: String ->
                calls += "source:$key"
                Mono.just("paid")
            },
            observed = { key ->
                calls += "projection:$key"
                Mono.just(Versioned(3, "pending"))
            },
            repairIfVersion = { key, version, expected ->
                calls += "repair:$key:$version:$expected"
                Mono.just(true)
            }
        ).asBlock("reconcile-result", key = { context: TaskFlow -> checkNotNull(context.completed?.result) },
            dryRun = { false })
        val service = patterns(serviceLogs).service(
            "task-and-projection",
            reconciliation,
            tasks.asBlock("accept-task").inState("enqueue", TaskFlow::command) { context, receipt ->
                context.copy(accepted = receipt)
            },
            polling.inState("await-result", { context: TaskFlow -> checkNotNull(context.accepted).id }) { context, status ->
                context.copy(completed = status)
            }
        )

        assertTrue(calls.isEmpty())
        StepVerifier.withVirtualTime { service.execute(TaskFlow("refresh-order"), "request-1") }
            .expectSubscription()
            .then { assertEquals(listOf("enqueue:refresh-order", "status:task-1"), calls) }
            .expectNoEvent(Duration.ofMillis(999))
            .thenAwait(Duration.ofMillis(1))
            .expectNext(RepairResult.REPAIRED)
            .expectComplete().verify(Duration.ofSeconds(3))

        assertEquals(listOf("enqueue:refresh-order", "status:task-1", "status:task-1"), calls.take(3))
        assertEquals(6, calls.size)
        assertEquals(setOf("source:order-1", "projection:order-1"), calls.subList(3, 5).toSet())
        assertEquals("repair:order-1:3:paid", calls.last())
        assertTrue(recipeLogs.isEmpty())
        assertTrue(serviceLogs.any { it.step == "repair-if-version" })
        assertTrue(serviceLogs.all { it.correlationId == "request-1" })
    }

    @Test
    fun `блок опроса повторяет временный сбой порта в рамках своего срока`() {
        var reads = 0
        val transient = IllegalStateException("порт временно недоступен")
        val patterns = BlueprintPatterns(
            StepExecutor(observer = {}),
            BlueprintStarterProperties(RetrySettings(maxRetries = 1, firstBackoff = Duration.ofMillis(20), jitter = 0.0)),
            BlueprintRetryClassifier { false }
        )
        val poll = patterns.polling(Duration.ofSeconds(1), Duration.ofSeconds(2), StepRetry.readOnly { it === transient })
            .asBlock("wait-for-order", read = { key: String ->
                assertEquals("order-1", key)
                if (++reads == 1) Mono.error(transient) else Mono.just("paid")
            }, terminal = { status -> status == "paid" })
        val service = patterns.service("confirm-order", poll, FlowBlock.sync("normalize", String::trim))

        StepVerifier.withVirtualTime { service.execute(" order-1 ") }
            .expectSubscription()
            .expectNoEvent(Duration.ofMillis(19))
            .thenAwait(Duration.ofMillis(1))
            .expectNext("paid")
            .expectComplete().verify(Duration.ofSeconds(3))
        assertEquals(2, reads)
    }

    private fun patterns(logs: MutableList<StepLog>): BlueprintPatterns = BlueprintPatterns(
        StepExecutor(observer = { logs += it }),
        BlueprintStarterProperties(),
        BlueprintRetryClassifier { false }
    )

    private data class TaskFlow(
        val command: String,
        val accepted: TaskAccepted? = null,
        val completed: TaskStatus<String>? = null
    )
}
