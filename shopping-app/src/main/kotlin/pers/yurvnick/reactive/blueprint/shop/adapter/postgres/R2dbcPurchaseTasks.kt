package pers.yurvnick.reactive.blueprint.shop.adapter.postgres

import com.fasterxml.jackson.databind.ObjectMapper
import org.springframework.data.domain.Sort
import org.springframework.data.r2dbc.core.R2dbcEntityOperations
import org.springframework.data.relational.core.query.Criteria.where
import org.springframework.data.relational.core.query.Query.query
import org.springframework.data.relational.core.query.Update.update
import pers.yurvnick.reactive.blueprint.core.FailureReport
import pers.yurvnick.reactive.blueprint.core.TaskState
import pers.yurvnick.reactive.blueprint.core.TaskStatus
import pers.yurvnick.reactive.blueprint.shop.adapter.postgres.entity.TaskEntity
import pers.yurvnick.reactive.blueprint.shop.dto.ClaimedPurchase
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseCommand
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseReply
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseState
import pers.yurvnick.reactive.blueprint.shop.port.PurchaseTasks
import reactor.core.publisher.Mono
import java.util.*

/** Хранит задания в PostgreSQL. После истечения аренды задание снова доступно для обработчика. */
class R2dbcPurchaseTasks(private val entities: R2dbcEntityOperations, private val mapper: ObjectMapper) :
    PurchaseTasks {
    override fun enqueue(command: PurchaseCommand): Mono<String> = Mono.defer {
        val id = UUID.randomUUID().toString()
        entities.insert(TaskEntity(id, command.orderId, command.sku, command.quantity, TaskState.PENDING.name))
            .thenReturn(id)
    }

    override fun status(id: String): Mono<TaskStatus<PurchaseReply>> =
        entities.selectOne(query(where("id").`is`(id)), TaskEntity::class.java).map { task ->
            val reply = task.replyState?.let {
                PurchaseReply(
                    task.orderId,
                    PurchaseState.valueOf(it),
                    checkNotNull(task.totalMinor),
                    checkNotNull(task.applied)
                )
            }
            val failure = task.failureReport?.let { mapper.readValue(it, FailureReport::class.java) }
            TaskStatus(TaskState.valueOf(task.state), reply, failure)
        }

    /** Берёт задание, только если его не успел забрать другой обработчик. */
    override fun claim(now: Long, leaseUntil: Long): Mono<ClaimedPurchase> = Mono.defer {
        val token = UUID.randomUUID().toString()
        val eligible = available(now)
        val candidate = query(eligible).sort(Sort.by("id")).limit(1)
        val lease = update("state", TaskState.RUNNING.name).set("leaseToken", token).set("leaseUntil", leaseUntil)
        entities.selectOne(candidate, TaskEntity::class.java).flatMap { task ->
            val stillAvailable = query(where("id").`is`(task.id).and(eligible))
            entities.update(stillAvailable, lease, TaskEntity::class.java).filter { it == 1L }
                .map { ClaimedPurchase(task.id, PurchaseCommand(task.orderId, task.sku, task.quantity), token) }
        }
    }

    /** Принимает результат, только пока токен аренды принадлежит этому обработчику. */
    override fun finish(claim: ClaimedPurchase, status: TaskStatus<PurchaseReply>): Mono<Void> {
        val reply = status.result
        val failure = status.failure?.let(mapper::writeValueAsString)
        val result = update("state", status.state.name).set("replyState", reply?.state?.name)
            .set("totalMinor", reply?.totalMinor).set("applied", reply?.applied)
            .set("failureReport", failure).set("leaseToken", null).set("leaseUntil", null)
        val owned = query(where("id").`is`(claim.id).and("leaseToken").`is`(claim.token))
        return entities.update(owned, result, TaskEntity::class.java).then()
    }

    private fun available(now: Long) = where("state").`is`(TaskState.PENDING.name)
        .or(where("state").`is`(TaskState.RUNNING.name).and("leaseUntil").lessThanOrEquals(now))
}
