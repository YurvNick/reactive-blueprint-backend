package pers.yurvnick.reactive.blueprint.shop.application

import pers.yurvnick.reactive.blueprint.core.CachePort
import pers.yurvnick.reactive.blueprint.core.FailureReport
import pers.yurvnick.reactive.blueprint.core.OutboxEvent
import pers.yurvnick.reactive.blueprint.core.StepExecutor
import pers.yurvnick.reactive.blueprint.shop.config.ShopConfiguration
import pers.yurvnick.reactive.blueprint.shop.domain.CatalogItem
import pers.yurvnick.reactive.blueprint.shop.domain.Purchase
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseCommand
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseReply
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseResult
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseState
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseWrite
import pers.yurvnick.reactive.blueprint.shop.port.PurchaseCatalog
import pers.yurvnick.reactive.blueprint.shop.port.PurchaseStore
import pers.yurvnick.reactive.blueprint.shop.validation.CatalogItemValidator
import pers.yurvnick.reactive.blueprint.shop.validation.OrderIdValidator
import pers.yurvnick.reactive.blueprint.shop.validation.QuantityValidator
import pers.yurvnick.reactive.blueprint.shop.validation.ShopValidation
import pers.yurvnick.reactive.blueprint.shop.validation.SkuValidator
import pers.yurvnick.reactive.blueprint.starter.BlueprintPatterns
import pers.yurvnick.reactive.blueprint.starter.BlueprintRetryClassifier
import pers.yurvnick.reactive.blueprint.starter.BlueprintStarterProperties
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.mockito.Mockito.mock
import org.mockito.Mockito.verify
import org.mockito.Mockito.verifyNoInteractions
import org.mockito.Mockito.`when`
import reactor.core.publisher.Mono
import reactor.test.StepVerifier

/** Проверяет компоненты, собранные фабрикой магазина: условную запись и формирование ответа. */
internal class PurchaseChainComponentTest {
    private val store = mock(PurchaseStore::class.java)
    private val patterns = BlueprintPatterns(StepExecutor(observer = {}), BlueprintStarterProperties(),
        BlueprintRetryClassifier { false })
    private val validation = ShopValidation(OrderIdValidator(), QuantityValidator(), SkuValidator(), CatalogItemValidator())

    @Test
    fun `подтвержденная покупка возвращает полученный от хранилища результат`() {
        val purchase = Purchase("order-1", "book", 2, 3000)
        val payload = PurchaseResult(purchase)
        val event = OutboxEvent(payload.eventId, payload)
        `when`(store.complete(purchase, "inbox-1", event)).thenReturn(Mono.just(PurchaseWrite(purchase, applied = true)))
        val service = service(CatalogItem("book", 1500))

        StepVerifier.create(service.place(PurchaseCommand("order-1", "book", 2), "inbox-1"))
            .expectNext(PurchaseReply("order-1", PurchaseState.CONFIRMED, 3000, applied = true))
            .verifyComplete()
        verify(store).complete(purchase, "inbox-1", event)
    }

    @Test
    fun `при ручной проверке ответ не требует записи или события`() {
        val service = service(CatalogItem("camera", 40000, requiresApproval = true))

        StepVerifier.create(service.place(PurchaseCommand("order-2", "camera", 1)))
            .expectNext(PurchaseReply("order-2", PurchaseState.REVIEW_REQUIRED, 40000))
            .verifyComplete()
        verifyNoInteractions(store)
    }

    @Test
    fun `пустой результат cache-aside доходит до проверки артикула и останавливает запись`() {
        val service = service(null)

        StepVerifier.create(service.place(PurchaseCommand("order-3", "unknown", 1)))
            .expectErrorSatisfies { failure ->
                val report = FailureReport.from(failure)
                assertEquals("PRODUCT_UNKNOWN", report.code)
                assertEquals("sku", report.violations.single().field)
                assertEquals("validate-reference", report.frames.first().operation)
            }
            .verify()
        verifyNoInteractions(store)
    }

    private fun service(item: CatalogItem?): PurchaseService {
        val configuration = ShopConfiguration()
        val cache = object : CachePort<String, CatalogItem> {
            override fun find(key: String): Mono<CatalogItem> = Mono.empty()
            override fun put(key: String, value: CatalogItem): Mono<Void> = Mono.empty()
        }
        val catalog = configuration.cachedPurchaseCatalog(patterns, PurchaseCatalog { Mono.justOrEmpty(item) }, cache)
        return configuration.purchaseService(patterns, catalog, store, validation)
    }
}
