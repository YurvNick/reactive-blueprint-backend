package pers.yurvnick.reactive.blueprint.shop.adapter.http

import pers.yurvnick.reactive.blueprint.core.ErrorResolver
import pers.yurvnick.reactive.blueprint.core.ErrorFrame
import pers.yurvnick.reactive.blueprint.core.FailureReport
import pers.yurvnick.reactive.blueprint.core.FlowFailure
import pers.yurvnick.reactive.blueprint.core.JsonEndpoints
import pers.yurvnick.reactive.blueprint.core.RestErrorHandler
import pers.yurvnick.reactive.blueprint.core.StateConflict
import pers.yurvnick.reactive.blueprint.core.ValidationFailure
import pers.yurvnick.reactive.blueprint.core.Violation
import pers.yurvnick.reactive.blueprint.shop.config.ShopErrorConfiguration
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseCommand
import pers.yurvnick.reactive.blueprint.shop.port.CatalogTemporarilyUnavailable
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test
import org.springframework.http.HttpStatus
import org.springframework.http.MediaType
import org.springframework.http.ProblemDetail
import org.springframework.test.web.reactive.server.WebTestClient
import org.springframework.web.reactive.function.server.RouterFunctions
import reactor.core.publisher.Mono
import reactor.core.scheduler.Schedulers

class RestErrorsTest {
    private val quantity = Violation("quantity", "PURCHASE_QUANTITY_INVALID", "Количество должно быть от 1 до 100.")

    @Test
    fun `REST возвращает нарушения и диагностический кадр без исходных данных`() {
        val failure = FlowFailure(listOf(ErrorFrame("step", "validation", quantity.code)),
            ValidationFailure(listOf(quantity)))
        val client = http { Mono.error(failure) }
        client.submit()
            .expectStatus().isEqualTo(422)
            .expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON)
            .expectHeader().exists("X-Correlation-Id")
            .expectBody(FailureReport::class.java).value { report ->
                assertEquals(quantity.code, report.code)
                assertEquals(listOf(quantity), report.violations)
                assertEquals("validation", report.frames.single().operation)
            }
    }

    @Test
    fun `REST различает конфликт недоступность и необработанный сбой`() {
        val secret = "secret-db-connection"
        http { Mono.error(StateConflict("PURCHASE_CONFLICT")) }.submit()
            .expectStatus().isEqualTo(409).expectBody(FailureReport::class.java).value {
                assertEquals("PURCHASE_CONFLICT", it.code)
            }
        http {
            Mono.error(FlowFailure(listOf(ErrorFrame("catalog", "read", "OPERATION_FAILED")),
                CatalogTemporarilyUnavailable(IllegalStateException(secret))))
        }.submit()
            .expectStatus().isEqualTo(503).expectBody(ProblemDetail::class.java).value {
                assertEquals("CATALOG_TEMPORARILY_UNAVAILABLE", it.properties?.get("code"))
                assertNull(it.detail)
            }
        http { Mono.error(IllegalStateException(secret)) }.submit()
            .expectStatus().is5xxServerError.expectBody(ProblemDetail::class.java).value {
                assertEquals("REQUEST_FAILED", it.properties?.get("code"))
                assertNull(it.detail)
            }
    }

    @Test
    fun `REST различает битый JSON и отсутствующий результат`() {
        http { Mono.empty() }.submit()
            .expectStatus().isNotFound.expectBody(FailureReport::class.java).value {
                assertEquals("RESULT_ABSENT", it.code)
            }
        http { error("обработчик не должен получить битый JSON") }.post().uri("/purchase")
            .contentType(MediaType.APPLICATION_JSON).bodyValue(byteArrayOf(123)).exchange()
            .expectStatus().isBadRequest.expectBody(FailureReport::class.java).value {
                assertEquals("INVALID_BODY", it.code)
            }
    }

    private fun http(service: (PurchaseCommand) -> Mono<PurchaseCommand>): WebTestClient {
        val errors = ErrorResolver(listOf(ShopErrorConfiguration().catalogErrors()))
        val endpoints = JsonEndpoints(Schedulers.immediate(), RestErrorHandler(errors))
        val routes = RouterFunctions.route()
            .POST("/purchase", endpoints.reactive(PurchaseCommand::class.java, HttpStatus.CREATED, service))
            .build()
        return WebTestClient.bindToRouterFunction(routes).build()
    }

    private fun WebTestClient.submit() = post().uri("/purchase")
        .contentType(MediaType.APPLICATION_JSON).bodyValue(PurchaseCommand("p1", "book", 0))
        .exchange()
}
