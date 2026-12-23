package pers.yurvnick.reactive.blueprint.shop.config

import pers.yurvnick.reactive.blueprint.core.AsyncTasks
import pers.yurvnick.reactive.blueprint.core.CachePort
import pers.yurvnick.reactive.blueprint.core.FlowBlock
import pers.yurvnick.reactive.blueprint.core.JsonEndpoints
import pers.yurvnick.reactive.blueprint.core.OutboxEvent
import pers.yurvnick.reactive.blueprint.core.asBlock
import pers.yurvnick.reactive.blueprint.shop.adapter.http.shopRoutes
import pers.yurvnick.reactive.blueprint.shop.adapter.postgres.R2dbcPurchaseTasks
import pers.yurvnick.reactive.blueprint.shop.adapter.redis.ShopCacheProperties
import pers.yurvnick.reactive.blueprint.shop.application.PurchaseService
import pers.yurvnick.reactive.blueprint.shop.application.PurchaseSteps
import pers.yurvnick.reactive.blueprint.shop.domain.CatalogItem
import pers.yurvnick.reactive.blueprint.shop.domain.PurchaseRules
import pers.yurvnick.reactive.blueprint.shop.dto.ConfirmedPurchase
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseCommand
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseContext
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseReply
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseResult
import pers.yurvnick.reactive.blueprint.shop.port.CatalogTemporarilyUnavailable
import pers.yurvnick.reactive.blueprint.shop.port.PurchaseCatalog
import pers.yurvnick.reactive.blueprint.shop.port.PurchaseStore
import pers.yurvnick.reactive.blueprint.shop.port.PurchaseTasks
import pers.yurvnick.reactive.blueprint.shop.validation.ShopValidation
import pers.yurvnick.reactive.blueprint.starter.BlueprintPatterns
import pers.yurvnick.reactive.blueprint.starter.Step
import pers.yurvnick.reactive.blueprint.starter.StepRetry
import com.fasterxml.jackson.databind.ObjectMapper
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.dao.TransientDataAccessException
import org.springframework.data.r2dbc.core.R2dbcEntityOperations
import org.springframework.scheduling.annotation.EnableScheduling

/** Связывает сценарий покупки, каталог, очередь заданий и HTTP-маршруты. */
@Configuration(proxyBeanMethods = false)
@EnableScheduling
@EnableConfigurationProperties(ShopCacheProperties::class)
internal class ShopConfiguration {
    /** Пустой результат Redis ведёт к чтению Cassandra. Сбой Redis передаётся обработчику ошибки. */
    @Bean
    fun cachedPurchaseCatalog(
        patterns: BlueprintPatterns,
        source: PurchaseCatalog,
        port: CachePort<String, CatalogItem>
    ): FlowBlock<String, CatalogItem> =
        patterns.cacheAside(port, source::item, recoverable = { false },
            sourceReadRetry = StepRetry.readOnly { it is CatalogTemporarilyUnavailable })
            .asBlock("catalog-cache")

    /** Задание переживает завершение HTTP и перезапуск процесса благодаря очереди PostgreSQL. */
    @Bean
    fun durablePurchaseTasks(entities: R2dbcEntityOperations, mapper: ObjectMapper): PurchaseTasks =
        R2dbcPurchaseTasks(entities, mapper)

    /**
     * Собирает сервис покупки из проверки, чтения, решения и ветки записи. HTTP, Kafka и
     * фоновые задания запускают одну и ту же сборку. Ответ строится после выбранной ветки.
     */
    @Bean
    fun purchaseService(
        patterns: BlueprintPatterns,
        catalog: FlowBlock<String, CatalogItem>,
        store: PurchaseStore,
        validation: ShopValidation
    ): PurchaseService {
        val outbox = patterns.outboxResult(
            commit = { confirmed: ConfirmedPurchase, event: OutboxEvent<PurchaseResult> ->
                store.complete(confirmed.purchase, confirmed.inboxId, event)
            },
            eventFor = { confirmed ->
                val result = PurchaseResult(confirmed.purchase)
                OutboxEvent(result.eventId, result)
            },
            commitRetry = StepRetry.idempotent { it is TransientDataAccessException }
        )
        val steps = PurchaseSteps(validation, PurchaseRules())
        val storePurchase = patterns.service<PurchaseContext, PurchaseContext>(
            "store-purchase",
            Step.reply("stored-purchase-context") { it },
            outbox.asBlock("atomic-outbox").inState("write-outbox", steps::confirmed) { context, write ->
                context.copy(write = write)
            }
        )
        val purchase = patterns.service(
            name = "purchase",
            blocks = listOf(
                Step.validate("validate-command", steps::validateCommand),
                Step.useOptional("load-catalog", block = catalog, input = { it.command.sku }) { context, item ->
                    context.copy(catalogItem = item)
                },
                Step.validate("validate-reference", steps::validateReference),
                Step.decide("decide", steps::decide),
                Step.branch("store-if-confirmed", whenState = steps::shouldStore, chain = storePurchase)
            ),
            result = Step.reply("purchase-reply", steps::reply)
        )
        return PurchaseService(purchase, store)
    }

    /** Квитанция возвращается только после регистрации задачи; чтение статуса безопасно повторять. */
    @Bean
    fun purchaseTasksTemplate(patterns: BlueprintPatterns, tasks: PurchaseTasks): AsyncTasks<PurchaseCommand, PurchaseReply> =
        patterns.asyncTasks(tasks, statusRetry = StepRetry.readOnly { it is TransientDataAccessException }) {
            id -> "/shop/tasks/$id"
        }

    @Bean
    fun purchaseRoutes(
        patterns: BlueprintPatterns,
        endpoints: JsonEndpoints,
        service: PurchaseService,
        template: AsyncTasks<PurchaseCommand, PurchaseReply>,
        validation: ShopValidation
    ) = shopRoutes(patterns, endpoints, service, template, validation)
}
