package pers.yurvnick.reactive.blueprint.shop.application.checkout

import pers.yurvnick.reactive.blueprint.core.FailureReport
import pers.yurvnick.reactive.blueprint.core.SagaRejected
import pers.yurvnick.reactive.blueprint.core.StepExecutor
import pers.yurvnick.reactive.blueprint.core.ValidationFailure
import pers.yurvnick.reactive.blueprint.shop.application.PurchaseService
import pers.yurvnick.reactive.blueprint.shop.config.CheckoutConfiguration
import pers.yurvnick.reactive.blueprint.shop.domain.CheckoutState
import pers.yurvnick.reactive.blueprint.shop.domain.CheckoutStatus
import pers.yurvnick.reactive.blueprint.shop.domain.Purchase
import pers.yurvnick.reactive.blueprint.shop.dto.CheckoutCommand
import pers.yurvnick.reactive.blueprint.shop.port.CheckoutJournal
import pers.yurvnick.reactive.blueprint.shop.port.CheckoutWallet
import pers.yurvnick.reactive.blueprint.shop.port.ProductReservations
import pers.yurvnick.reactive.blueprint.shop.validation.CheckoutOrderIdValidator
import pers.yurvnick.reactive.blueprint.shop.validation.WalletIdValidator
import pers.yurvnick.reactive.blueprint.starter.BlueprintPatterns
import pers.yurvnick.reactive.blueprint.starter.BlueprintRetryClassifier
import pers.yurvnick.reactive.blueprint.starter.BlueprintStarterProperties
import java.time.Duration
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import org.mockito.Mockito.mock
import org.mockito.Mockito.verifyNoInteractions
import org.mockito.Mockito.`when`
import reactor.core.publisher.Mono
import reactor.test.StepVerifier

/** Проверяет последовательность фиксации результата и отмены действий при отказе. */
internal class CheckoutComponentTest {
    private val patterns = BlueprintPatterns(StepExecutor(observer = {}), BlueprintStarterProperties(), BlueprintRetryClassifier { false })
    private val configuration = CheckoutConfiguration()

    @ParameterizedTest
    @EnumSource(CheckoutStatus::class, names = ["PAID", "COMPENSATED", "RECONCILIATION_REQUIRED"])
    fun `результат оплаты определяет компенсацию и сохраняется перед ответом`(status: CheckoutStatus) {
        val calls = mutableListOf<String>()
        val inventory = object : ProductReservations {
            override fun reserve(state: CheckoutState): Mono<Void> = record("резерв")
            override fun release(state: CheckoutState): Mono<Void> = record("снятие резерва")
            private fun record(name: String): Mono<Void> = Mono.fromRunnable { calls += name }
        }
        val wallet = object : CheckoutWallet {
            override fun authorize(state: CheckoutState): Mono<Void> = Mono.fromRunnable { calls += "авторизация" }
            override fun capture(state: CheckoutState): Mono<Void> = Mono.defer {
                calls += "списание"
                when (status) {
                    CheckoutStatus.PAID -> Mono.empty()
                    CheckoutStatus.COMPENSATED -> Mono.error(SagaRejected("PAYMENT_REJECTED"))
                    else -> Mono.error(IllegalStateException("Нет ответа"))
                }
            }
            override fun cancelAuthorization(state: CheckoutState): Mono<Void> = Mono.fromRunnable { calls += "отмена авторизации" }
        }
        val journal = object : CheckoutJournal {
            override fun claim(state: CheckoutState): Mono<Boolean> = Mono.just(true)
            override fun status(orderId: String): Mono<CheckoutStatus> = Mono.empty()
            override fun finish(orderId: String, status: CheckoutStatus): Mono<Void> =
                Mono.fromRunnable { calls += "сохранён ${status.name}" }
        }
        val purchases = mock(PurchaseService::class.java)
        `when`(purchases.find("order-1")).thenReturn(Mono.just(Purchase("order-1", "book", 1, 1500)))
        val service = configuration.checkoutService(
            patterns, purchases, inventory, wallet, journal, WalletIdValidator(), CheckoutOrderIdValidator()
        )
        val expected = listOf("резерв", "авторизация", "списание") +
            if (status == CheckoutStatus.COMPENSATED) listOf("отмена авторизации", "снятие резерва") else emptyList()
        val sagaCode = when (status) {
            CheckoutStatus.COMPENSATED -> "COMPENSATED"
            CheckoutStatus.RECONCILIATION_REQUIRED -> "RECONCILIATION_REQUIRED"
            else -> null
        }

        StepVerifier.create(service.checkout(CheckoutCommand("order-1", "wallet-1")))
            .assertNext {
                assertEquals(status, it.status)
                assertEquals(expected + "сохранён ${status.name}", calls)
                assertEquals(sagaCode, it.failure?.frames?.lastOrNull { frame -> frame.component == "saga" }?.code)
                if (sagaCode != null) {
                    assertTrue(checkNotNull(it.failure).frames.any { frame -> frame.operation == "payment-saga" })
                }
            }.expectComplete().verify(Duration.ofSeconds(2))
    }

    @Test
    fun `поля команды проверяются до чтения покупки`() {
        val journal = mock(CheckoutJournal::class.java)
        val purchases = mock(PurchaseService::class.java)
        val inventory = mock(ProductReservations::class.java)
        val wallet = mock(CheckoutWallet::class.java)
        val service = configuration.checkoutService(
            patterns, purchases, inventory, wallet, journal, WalletIdValidator(), CheckoutOrderIdValidator()
        )

        StepVerifier.create(service.checkout(CheckoutCommand(" ", " "))).expectErrorSatisfies { failure ->
            val invalid = assertInstanceOf(ValidationFailure::class.java, FailureReport.originalCause(failure))
            assertEquals(listOf("orderId", "walletId"), invalid.violations.map { it.field })
        }.verify(Duration.ofSeconds(2))
        verifyNoInteractions(purchases, inventory, wallet, journal)
    }
}
