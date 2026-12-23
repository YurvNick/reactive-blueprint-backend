package pers.yurvnick.reactive.blueprint.shop.adapter.http

import pers.yurvnick.reactive.blueprint.core.AsyncTasks
import pers.yurvnick.reactive.blueprint.core.InvalidCommand
import pers.yurvnick.reactive.blueprint.core.JsonEndpoints
import pers.yurvnick.reactive.blueprint.shop.adapter.postgres.R2dbcResultProjection
import pers.yurvnick.reactive.blueprint.shop.application.PurchaseBatchSteps
import pers.yurvnick.reactive.blueprint.shop.application.PurchaseService
import pers.yurvnick.reactive.blueprint.shop.application.checkout.CheckoutService
import pers.yurvnick.reactive.blueprint.shop.domain.CheckoutStatus
import pers.yurvnick.reactive.blueprint.shop.dto.BatchReply
import pers.yurvnick.reactive.blueprint.shop.dto.BatchRequest
import pers.yurvnick.reactive.blueprint.shop.dto.CheckoutCommand
import pers.yurvnick.reactive.blueprint.shop.dto.CheckoutStatusReply
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseBatchContext
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseCommand
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseReply
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseResult
import pers.yurvnick.reactive.blueprint.shop.dto.ReconcileReply
import pers.yurvnick.reactive.blueprint.shop.dto.ReconcileRequest
import pers.yurvnick.reactive.blueprint.shop.dto.ResultSnapshot
import pers.yurvnick.reactive.blueprint.shop.dto.TaskWaitContext
import pers.yurvnick.reactive.blueprint.shop.validation.BatchSizeValidator
import pers.yurvnick.reactive.blueprint.starter.BlueprintPatterns
import pers.yurvnick.reactive.blueprint.starter.Step
import pers.yurvnick.reactive.blueprint.starter.StepRetry
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.dao.TransientDataAccessException
import org.springframework.http.HttpStatus
import org.springframework.web.reactive.function.server.RouterFunction
import org.springframework.web.reactive.function.server.RouterFunctions
import org.springframework.web.reactive.function.server.ServerResponse
import reactor.core.publisher.Mono

/** Связывает блоки и паттерны с HTTP-сценариями импорта, опроса задания, оплаты и сверки. */
@Configuration(proxyBeanMethods = false)
internal class WorkflowRoutesConfiguration {
    @Bean
    fun workflowRoutes(
        patterns: BlueprintPatterns,
        endpoints: JsonEndpoints,
        purchases: PurchaseService,
        tasks: AsyncTasks<PurchaseCommand, PurchaseReply>,
        projections: R2dbcResultProjection,
        checkout: CheckoutService,
        batchSize: BatchSizeValidator
    ): RouterFunction<ServerResponse> {
        val batchSteps = PurchaseBatchSteps(batchSize)
        val batch = patterns.batch().asBlock(
            "purchase-batch",
            concurrency = 4,
            idFor = { row: IndexedValue<PurchaseCommand> -> (row.index + 1).toString() },
            operation = purchases.asBlock("place-purchase", IndexedValue<PurchaseCommand>::value)
        )
        val imports = patterns.service<PurchaseBatchContext, BatchReply>(
            name = "import-purchases",
            blocks = listOf(
                Step.validate("check-size", batchSteps::validate),
                Step.use("process-batch", batch, input = { it.request.purchases.withIndex() }) { context, outcomes ->
                    context.copy(outcomes = outcomes)
                }
            ),
            result = Step.reply("batch-reply", batchSteps::reply)
        )

        val waitForTask = patterns.purchaseTaskStatusService(tasks)

        val retryRead = StepRetry.readOnly { it is TransientDataAccessException }
        val reconcile = patterns.reconciliation(
            authoritative = { id: String ->
                purchases.find(id).switchIfEmpty(Mono.error { InvalidCommand("PURCHASE_NOT_FOUND") })
                    .map { ResultSnapshot(PurchaseResult(it)) }
            },
            observed = projections::observed,
            repairIfVersion = projections::repair,
            authoritativeRetry = retryRead,
            observedRetry = retryRead
        ).asBlock(
            name = "compare-and-repair",
            key = ReconcileRequest::orderId,
            dryRun = ReconcileRequest::dryRun
        )
        val reconcilePurchase = patterns.service<ReconcileRequest, ReconcileReply>(
            name = "reconcile-purchase-result",
            result = reconcile.inState("reconciliation-reply", input = { it }) { _, outcome ->
                ReconcileReply(outcome)
            }
        )

        val checkoutHandler = endpoints.respond(CheckoutCommand::class.java, checkout::checkout) {
            when (it.status) {
                CheckoutStatus.PAID -> ServerResponse.ok()
                CheckoutStatus.COMPENSATED -> ServerResponse.status(409)
                else -> ServerResponse.status(503)
            }
        }
        val lookupCheckout = patterns.lookupService("read-checkout-status", checkout::status, ::CheckoutStatusReply)
        return RouterFunctions.route()
            .POST("/shop/orders/batch", endpoints.reactive(BatchRequest::class.java, HttpStatus.OK) {
                imports.execute(PurchaseBatchContext(it))
            })
            .POST("/shop/checkout", checkoutHandler)
            .GET("/shop/checkout/{id}", endpoints.read { request ->
                lookupCheckout.execute(LookupContext(request.pathVariable("id")))
            })
            .POST("/shop/results/reconcile", endpoints.reactive(ReconcileRequest::class.java, HttpStatus.OK) {
                reconcilePurchase.execute(it)
            })
            .GET("/shop/tasks/{id}/await", endpoints.read { request ->
                waitForTask.execute(TaskWaitContext(request.pathVariable("id")))
            })
            .build()
    }
}
