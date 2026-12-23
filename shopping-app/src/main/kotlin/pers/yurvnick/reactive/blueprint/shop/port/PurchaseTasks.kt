package pers.yurvnick.reactive.blueprint.shop.port

import pers.yurvnick.reactive.blueprint.core.TaskQueue
import pers.yurvnick.reactive.blueprint.core.TaskStatus
import pers.yurvnick.reactive.blueprint.shop.dto.ClaimedPurchase
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseCommand
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseReply
import reactor.core.publisher.Mono

/** Очередь фоновых покупок. Временное право на выполнение задания позволяет другому обработчику продолжить работу после сбоя. */
interface PurchaseTasks : TaskQueue<PurchaseCommand, PurchaseReply> {
    /** Передаёт доступное задание обработчику до срока [leaseUntil]. Пустой результат означает, что этот вызов задание не получил. */
    fun claim(now: Long, leaseUntil: Long): Mono<ClaimedPurchase>

    /** Сохраняет результат, если токен из [claim] ещё принадлежит текущему обработчику. */
    fun finish(claim: ClaimedPurchase, status: TaskStatus<PurchaseReply>): Mono<Void>
}
