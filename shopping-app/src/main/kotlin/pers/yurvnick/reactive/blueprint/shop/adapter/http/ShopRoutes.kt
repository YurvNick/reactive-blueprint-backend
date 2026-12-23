package pers.yurvnick.reactive.blueprint.shop.adapter.http

import org.springframework.web.reactive.function.server.RouterFunctions
import org.springframework.web.reactive.function.server.ServerResponse
import pers.yurvnick.reactive.blueprint.core.AsyncTasks
import pers.yurvnick.reactive.blueprint.core.FlowBlock
import pers.yurvnick.reactive.blueprint.core.JsonEndpoints
import pers.yurvnick.reactive.blueprint.core.asBlock
import pers.yurvnick.reactive.blueprint.shop.application.PurchaseService
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseCommand
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseReply
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseState
import pers.yurvnick.reactive.blueprint.shop.validation.ShopValidation
import pers.yurvnick.reactive.blueprint.starter.BlueprintPatterns
import java.net.URI

/** Связывает веб-маршруты с сервисами покупки, регистрации задания и чтения. */
internal fun shopRoutes(
    patterns: BlueprintPatterns,
    endpoints: JsonEndpoints,
    service: PurchaseService,
    tasks: AsyncTasks<PurchaseCommand, PurchaseReply>,
    validation: ShopValidation
): org.springframework.web.reactive.function.server.RouterFunction<ServerResponse> {
    val submit = patterns.service(
        "submit-purchase",
        tasks.asBlock("enqueue-task"),
        FlowBlock.sync("validate-command") { command -> command.also(validation::validateCommand) }
    )
    val lookupPurchase = patterns.lookupService("read-purchase", service::find) { _, value -> value }
    val lookupTask = patterns.service("read-purchase-task", tasks.statusBlock("read-status"))
    val lookupResult = patterns.lookupService("read-purchase-result", service::result) { _, value -> value }
    return RouterFunctions.route()
        .POST("/shop/orders", endpoints.respond(PurchaseCommand::class.java, { service.place(it) }) { reply ->
            if (reply.state == PurchaseState.CONFIRMED && reply.applied)
                ServerResponse.created(URI.create("/shop/orders/${reply.orderId}"))
            else ServerResponse.ok()
        })
        .POST("/shop/orders/async", endpoints.accepted(PurchaseCommand::class.java) { command ->
            submit.execute(command)
        })
        .GET(
            "/shop/orders/{id}",
            endpoints.read { request -> lookupPurchase.execute(LookupContext(request.pathVariable("id"))) })
        .GET("/shop/tasks/{id}", endpoints.read { request -> lookupTask.execute(request.pathVariable("id")) })
        .GET(
            "/shop/results/{id}",
            endpoints.read { request -> lookupResult.execute(LookupContext(request.pathVariable("id"))) })
        .build()
}
