package pers.yurvnick.reactive.blueprint.shop.config

import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import pers.yurvnick.reactive.blueprint.shop.application.PurchaseJobSteps
import pers.yurvnick.reactive.blueprint.shop.application.PurchaseService
import pers.yurvnick.reactive.blueprint.shop.application.PurchaseWorker
import pers.yurvnick.reactive.blueprint.shop.dto.ClaimedPurchase
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseJobContext
import pers.yurvnick.reactive.blueprint.shop.port.PurchaseTasks
import pers.yurvnick.reactive.blueprint.starter.BlueprintPatterns
import pers.yurvnick.reactive.blueprint.starter.Step

/** Порядок выполнения задания задаётся в одном месте, включая условия сохранения. */
@Configuration(proxyBeanMethods = false)
internal class PurchaseWorkerConfiguration {
    /** Соединяет получение аренды, выполнение покупки и запись результата задания. */
    @Bean
    fun purchaseWorker(patterns: BlueprintPatterns, tasks: PurchaseTasks, service: PurchaseService): PurchaseWorker {
        val steps = PurchaseJobSteps(tasks, service)
        val processing = patterns.service(
            name = "purchase-worker",
            blocks = listOf(
                Step.writeOptional<PurchaseJobContext, ClaimedPurchase>(
                    "claim-task", call = { steps.claim() }, enrich = { context, claim -> context.copy(claim = claim) }
                ),
                Step.writeOptional(
                    "place-purchase", whenState = { it.claim != null },
                    call = steps::place, recover = steps::recordFailure, enrich = steps::recordSuccess
                ),
                Step.writeEffect("finish-task", whenState = { it.status != null }, action = steps::finish)
            ),
            result = Step.reply("worker-complete") { Unit }
        )
        return PurchaseWorker(processing)
    }
}
