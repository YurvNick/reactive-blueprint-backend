package pers.yurvnick.reactive.blueprint.shop.adapter.kafka

import pers.yurvnick.reactive.blueprint.core.Delivery
import pers.yurvnick.reactive.blueprint.core.DeliveryFlow
import pers.yurvnick.reactive.blueprint.core.DeliveryResult
import pers.yurvnick.reactive.blueprint.core.ErrorClassification
import pers.yurvnick.reactive.blueprint.core.ErrorClassifier
import pers.yurvnick.reactive.blueprint.core.ErrorFrame
import pers.yurvnick.reactive.blueprint.core.ErrorKind
import pers.yurvnick.reactive.blueprint.core.ErrorResolver
import pers.yurvnick.reactive.blueprint.core.FlowFailure
import pers.yurvnick.reactive.blueprint.core.Inbox
import pers.yurvnick.reactive.blueprint.core.StateConflict
import pers.yurvnick.reactive.blueprint.core.StepExecutor
import pers.yurvnick.reactive.blueprint.core.ValidationFailure
import pers.yurvnick.reactive.blueprint.core.Violation
import pers.yurvnick.reactive.blueprint.shop.config.ShopErrorConfiguration
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseCommand
import pers.yurvnick.reactive.blueprint.shop.port.CatalogTemporarilyUnavailable
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Test
import reactor.core.publisher.Mono
import reactor.test.StepVerifier
import java.time.Duration

class KafkaErrorHandlerTest {
    private val quantity = Violation("quantity", "PURCHASE_QUANTITY_INVALID", "Количество должно быть от 1 до 100.")

    @Test
    fun `Kafka публикует структурированный отказ и подтверждает его после DLQ`() {
        val handler = KafkaErrorHandler(ErrorResolver())
        val calls = mutableListOf<String>()
        val flow = DeliveryFlow<PurchaseCommand>(
            "purchase",
            inbox = { Mono.error(ValidationFailure(listOf(quantity))) },
            deadLetters = { letter ->
                Mono.fromRunnable {
                    assertEquals(quantity.code, letter.code)
                    assertEquals(listOf(quantity), letter.violations)
                    calls += "dlq"
                }
            },
            deadLetterReport = handler::deadLetterReport,
            steps = StepExecutor(observer = {})
        )
        StepVerifier.create(flow.handle(Delivery("e", PurchaseCommand("order", "book", 0))) {
            Mono.fromRunnable { calls += "ack" }
        })
            .expectNext(DeliveryResult.DEAD_LETTERED).expectComplete().verify(Duration.ofSeconds(2))
        assertEquals(listOf("dlq", "ack"), calls)
    }

    @Test
    fun `Kafka оставляет временный сбой каталога для повтора без отправки в DLQ и ack`() {
        val handler = KafkaErrorHandler(ErrorResolver(listOf(ShopErrorConfiguration().catalogErrors())))
        val unavailable = CatalogTemporarilyUnavailable(IllegalStateException())
        val flow = DeliveryFlow(
            "purchase", Inbox<PurchaseCommand> { Mono.error(unavailable) },
            deadLetters = { error("Временный сбой не должен попасть в DLQ") },
            deadLetterReport = handler::deadLetterReport,
            steps = StepExecutor(observer = {})
        )
        StepVerifier.create(flow.handle(Delivery("e", PurchaseCommand("order", "book", 1))) {
            error("Временный сбой не должен подтверждать запись")
        }).expectErrorSatisfies {
            assertSame(unavailable, (it as FlowFailure).cause)
        }.verify(Duration.ofSeconds(2))
    }

    @Test
    fun `Kafka берёт код постоянного отказа из правила приложения и сохраняет кадры`() {
        val custom = IllegalArgumentException("данные драйвера")
        val classifier = ErrorClassifier { error ->
            if (error === custom) ErrorClassification("CUSTOM_CONFLICT", ErrorKind.CONFLICT) else null
        }
        val handler = KafkaErrorHandler(ErrorResolver(listOf(classifier)))
        val frames = listOf(ErrorFrame("store", "validate", "OPERATION_FAILED"))
        val report = checkNotNull(handler.deadLetterReport(FlowFailure(frames, custom)))
        assertEquals("CUSTOM_CONFLICT", report.code)
        assertEquals(frames, report.frames)

        val invalid = StateConflict("PURCHASE_CONFLICT")
        assertEquals(invalid.code, handler.deadLetterReport(FlowFailure(frames, invalid))?.code)
    }
}
