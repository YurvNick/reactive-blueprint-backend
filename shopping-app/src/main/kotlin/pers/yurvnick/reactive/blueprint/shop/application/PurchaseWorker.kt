package pers.yurvnick.reactive.blueprint.shop.application

import pers.yurvnick.reactive.blueprint.core.FailureReport
import pers.yurvnick.reactive.blueprint.core.FlowFailure
import pers.yurvnick.reactive.blueprint.core.InvalidCommand
import pers.yurvnick.reactive.blueprint.core.TaskState
import pers.yurvnick.reactive.blueprint.core.TaskStatus
import pers.yurvnick.reactive.blueprint.shop.dto.ClaimedPurchase
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseJobContext
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseReply
import pers.yurvnick.reactive.blueprint.shop.port.PurchaseTasks
import pers.yurvnick.reactive.blueprint.starter.ReactiveChain
import org.slf4j.LoggerFactory
import org.springframework.scheduling.annotation.Scheduled
import reactor.core.publisher.Mono
import java.time.Duration

/** Планировщик подписывается на цепочку один раз за запуск. */
internal class PurchaseWorker(private val chain: ReactiveChain<PurchaseJobContext, Unit>) {
    /** Пытается взять и выполнить одно задание. */
    @Scheduled(fixedDelayString = "\${blueprint.shop.worker-delay-ms:100}")
    fun tick(): Mono<Void> = chain.execute(PurchaseJobContext()).then()
}

/** Предоставляет операции фоновой задачи для сборки в конфигурации Spring. */
internal class PurchaseJobSteps(private val tasks: PurchaseTasks, private val service: PurchaseService) {
    /** Запрашивает задание с арендой в 30 секунд. */
    fun claim(): Mono<ClaimedPurchase> {
        val now = System.currentTimeMillis()
        return tasks.claim(now, now + 30_000)
    }

    /** Вызывает сценарий покупки с отдельным сроком выполнения. */
    fun place(context: PurchaseJobContext): Mono<PurchaseReply> =
        service.place(checkNotNull(context.claim).command).timeout(Duration.ofSeconds(10))

    /** Добавляет к контексту успешный результат, если сценарий вернул покупку. */
    fun recordSuccess(context: PurchaseJobContext, reply: PurchaseReply?): PurchaseJobContext =
        context.copy(status = reply?.let { TaskStatus(TaskState.SUCCEEDED, it) })

    /** Готовит статус для отказа по правилам. После временного сбоя аренда истечёт. */
    fun recordFailure(context: PurchaseJobContext, failure: FlowFailure): PurchaseJobContext {
        val id = checkNotNull(context.claim).id
        val original = FailureReport.originalCause(failure)
        if (original is InvalidCommand) {
            logger.info("Задание {} отклонено: {}", id, original.code)
            return context.copy(status = TaskStatus(TaskState.FAILED, failure = FailureReport.from(failure)))
        }
        logger.warn("Задание {} будет доступно после истечения аренды", id, failure)
        return context
    }

    /** Сохраняет статус, пока токен аренды принадлежит текущему обработчику. */
    fun finish(context: PurchaseJobContext): Mono<Void> =
        tasks.finish(checkNotNull(context.claim), checkNotNull(context.status))

    private companion object {
        val logger = LoggerFactory.getLogger(PurchaseJobSteps::class.java)
    }
}
