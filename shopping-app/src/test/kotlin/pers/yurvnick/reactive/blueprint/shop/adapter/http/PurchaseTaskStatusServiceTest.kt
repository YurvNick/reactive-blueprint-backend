package pers.yurvnick.reactive.blueprint.shop.adapter.http

import pers.yurvnick.reactive.blueprint.core.FailureReport
import pers.yurvnick.reactive.blueprint.core.StepExecutor
import pers.yurvnick.reactive.blueprint.core.TaskQueue
import pers.yurvnick.reactive.blueprint.core.TaskState
import pers.yurvnick.reactive.blueprint.core.TaskStatus
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseCommand
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseReply
import pers.yurvnick.reactive.blueprint.shop.dto.TaskWaitContext
import pers.yurvnick.reactive.blueprint.starter.BlueprintPatterns
import pers.yurvnick.reactive.blueprint.starter.BlueprintRetryClassifier
import pers.yurvnick.reactive.blueprint.starter.BlueprintStarterProperties
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import reactor.core.publisher.Mono
import reactor.test.StepVerifier
import java.time.Duration

class PurchaseTaskStatusServiceTest {
    @Test
    fun `после дедлайна опрос отменяет текущее чтение и один раз запрашивает свежий статус`() {
        val reads = mutableListOf<String>()
        var cancelled = false
        val fresh = TaskStatus<PurchaseReply>(TaskState.PENDING)
        val service = service { id ->
            reads += id
            when (reads.size) {
                1 -> Mono.just(TaskStatus(TaskState.RUNNING))
                2 -> Mono.never<TaskStatus<PurchaseReply>>().doOnCancel { cancelled = true }
                3 -> Mono.just(fresh)
                else -> error("Опрос продолжился после дедлайна")
            }
        }

        StepVerifier.withVirtualTime { service.execute(TaskWaitContext("task-1")) }
            .expectSubscription()
            .expectNoEvent(Duration.ofMillis(1999))
            .then {
                assertEquals(listOf("task-1", "task-1"), reads)
                assertFalse(cancelled)
            }
            .thenAwait(Duration.ofMillis(1))
            .expectNext(fresh)
            .expectComplete()
            .verify(Duration.ofSeconds(2))

        assertTrue(cancelled)
        assertEquals(listOf("task-1", "task-1", "task-1"), reads)
    }

    @Test
    fun `ошибка чтения во время опроса передаётся обработчику без повторного чтения статуса`() {
        var reads = 0
        val unavailable = IllegalStateException("Хранилище недоступно")
        val service = service {
            if (++reads == 1) Mono.just(TaskStatus(TaskState.RUNNING)) else Mono.error(unavailable)
        }

        StepVerifier.create(service.execute(TaskWaitContext("task-1")))
            .expectErrorSatisfies { assertSame(unavailable, FailureReport.originalCause(it)) }
            .verify(Duration.ofSeconds(2))

        assertEquals(2, reads)
    }

    private fun service(read: (String) -> Mono<TaskStatus<PurchaseReply>>) = patterns.run {
        val queue = object : TaskQueue<PurchaseCommand, PurchaseReply> {
            override fun enqueue(command: PurchaseCommand): Mono<String> = error("Нужен только статус задания")
            override fun status(id: String): Mono<TaskStatus<PurchaseReply>> = read(id)
        }
        purchaseTaskStatusService(asyncTasks(queue) { "/shop/tasks/$it" })
    }

    private val patterns = BlueprintPatterns(
        StepExecutor(observer = {}),
        BlueprintStarterProperties(),
        BlueprintRetryClassifier { false }
    )
}
