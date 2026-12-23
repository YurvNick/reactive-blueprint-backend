package pers.yurvnick.reactive.blueprint.shop.adapter.kafka

import pers.yurvnick.reactive.blueprint.core.Delivery
import pers.yurvnick.reactive.blueprint.core.DeliveryFlow
import pers.yurvnick.reactive.blueprint.core.DeliveryResult
import pers.yurvnick.reactive.blueprint.core.ExecutionContext
import pers.yurvnick.reactive.blueprint.shop.dto.KafkaCommandContext
import pers.yurvnick.reactive.blueprint.shop.dto.KafkaDeliveryContext
import pers.yurvnick.reactive.blueprint.shop.dto.KafkaPayload
import pers.yurvnick.reactive.blueprint.shop.dto.KafkaResultContext
import pers.yurvnick.reactive.blueprint.shop.dto.OutboxDrainContext
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseCommand
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseResult
import pers.yurvnick.reactive.blueprint.shop.port.PurchaseStore
import pers.yurvnick.reactive.blueprint.starter.BlueprintPatterns
import pers.yurvnick.reactive.blueprint.starter.ReactiveChain
import pers.yurvnick.reactive.blueprint.starter.Step
import pers.yurvnick.reactive.blueprint.starter.StepRetry
import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.clients.consumer.Consumer
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.dao.TransientDataAccessException
import org.springframework.kafka.annotation.EnableKafka
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.kafka.config.TopicBuilder
import org.springframework.scheduling.annotation.Scheduled
import reactor.core.publisher.Mono
import reactor.util.retry.Retry
import java.time.Duration

internal const val COMMANDS = "purchase.commands"
internal const val RESULTS = "purchase.results"
internal const val DEAD_LETTERS = "purchase.dlq"

/**
 * Собирает обработчики Kafka и планировщик публикации outbox. Входящая команда подтверждается
 * после сохранения покупки. Если отправка результата прервётся, outbox позволит её продолжить.
 */
@Configuration(proxyBeanMethods = false)
@EnableKafka
@EnableConfigurationProperties(PurchaseKafkaProperties::class)
internal class PurchaseKafkaConfiguration(private val properties: PurchaseKafkaProperties) {
    /** Топик команд. Ключ сообщения используется для поиска в inbox. */
    @Bean fun purchaseCommandsTopic(): NewTopic = topic(COMMANDS)
    /** Топик результатов уже сохранённых покупок. */
    @Bean fun purchaseResultsTopic(): NewTopic = topic(RESULTS)
    /** Топик для сообщений, с которыми обработчик не может продолжить работу. */
    @Bean fun purchaseDeadLettersTopic(): NewTopic = topic(DEAD_LETTERS)

    /** Собирает сервисы команды и результата из блоков. Inbox и DLQ используют одну политику отказа. */
    @Bean
    fun purchaseKafkaListeners(
        patterns: BlueprintPatterns,
        steps: PurchaseKafkaSteps,
        publisher: PurchaseKafkaPublisher,
        errors: KafkaErrorHandler,
        activeDeliveries: KafkaInFlightDeliveries
    ): PurchaseKafkaListeners {
        val commandInbox = patterns.service(
            name = "apply-purchase-command",
            blocks = listOf(
                Step.validate("check-event-id", steps::checkInboxKey),
                Step.enrich("decode-command", steps::decodeCommand),
                Step.readOptional("find-inbox-record", whenState = { it.inboxId != null },
                    call = steps::findExistingPurchase, enrich = { context, purchase -> context.copy(existing = purchase) }),
                Step.validate("check-repeated-command", steps::checkRepeatedCommand),
                Step.write("place-purchase", whenState = { it.existing == null },
                    call = steps::placePurchase, enrich = { context, reply -> context.copy(reply = reply) })
            ),
            result = Step.reply("read-purchase-decision", steps::finishCommand)
        )
        val commands = patterns.delivery<KafkaPayload<PurchaseCommand>>(
            "purchase-commands",
            inbox = commandInbox.asBlock("command-inbox").mapInput("apply-once") { delivery ->
                KafkaCommandContext(delivery, delivery.eventId.takeIf { properties.inboxEnabled })
            },
            deadLetters = publisher::publishDeadLetter,
            deadLetterReport = errors::deadLetterReport
        )
        val resultInbox = patterns.service(
            name = "apply-purchase-result",
            blocks = listOf(
                Step.enrich("decode-result", steps::decodeResult),
                Step.validate("check-result-id", steps::checkResultKey),
                Step.write("save-result", retry = StepRetry.idempotent { it is TransientDataAccessException },
                    call = steps::recordResult, enrich = { context, applied -> context.copy(applied = applied) })
            ),
            result = Step.reply("read-result-decision", steps::finishResult)
        )
        val results = patterns.delivery<KafkaPayload<PurchaseResult>>(
            "purchase-results",
            inbox = resultInbox.asBlock("result-inbox").mapInput("apply-once") { delivery ->
                KafkaResultContext(delivery)
            },
            deadLetters = publisher::publishDeadLetter,
            deadLetterReport = errors::deadLetterReport
        )
        return PurchaseKafkaListeners(
            deliveryService(patterns, "listen-purchase-commands", commands),
            deliveryService(patterns, "listen-purchase-results", results),
            errors,
            activeDeliveries
        )
    }

    /** Подключает публикацию результатов. При временной ошибке обновления outbox отметку можно записать повторно. */
    @Bean
    fun purchaseOutboxWorker(
        patterns: BlueprintPatterns,
        store: PurchaseStore,
        publisher: PurchaseKafkaPublisher
    ): PurchaseOutboxWorker {
        val relay = patterns.relay(store, publish = publisher::publishResult,
            markSentRetry = StepRetry.idempotent { it is TransientDataAccessException })
        val publication = patterns.service<OutboxDrainContext, String>(
            "publish-outbox",
            Step.reply("confirm-published-event") { context -> checkNotNull(context.eventId) },
            relay.asBlock("outbox-relay").inState("drain-outbox", OutboxDrainContext::limit) { context, eventId ->
                context.copy(eventId = eventId)
            }
        )
        return PurchaseOutboxWorker(publication)
    }

    private fun <T : Any> deliveryService(
        patterns: BlueprintPatterns,
        name: String,
        delivery: DeliveryFlow<KafkaPayload<T>>
    ): ReactiveChain<KafkaDeliveryContext<T>, DeliveryResult> = patterns.service(
        name,
        Step.reply("complete-record") { context: KafkaDeliveryContext<T> -> checkNotNull(context.result) },
        delivery.asBlock("inbox-or-dlq")
            .inState("deliver-record", KafkaDeliveryContext<T>::delivery) { context, result ->
                context.copy(result = result)
            }
    )

    private fun topic(name: String) = TopicBuilder.name(name).partitions(properties.partitions).replicas(1).build()
}

/**
 * Spring Kafka подписывается на результат одной записи и подтверждает его после завершения.
 * Повторы остаются внутри того же результата, поэтому контейнер ждёт эту запись и продолжает poll.
 */
internal class PurchaseKafkaListeners(
    private val commands: ReactiveChain<KafkaDeliveryContext<PurchaseCommand>, DeliveryResult>,
    private val results: ReactiveChain<KafkaDeliveryContext<PurchaseResult>, DeliveryResult>,
    private val errors: KafkaErrorHandler,
    private val activeDeliveries: KafkaInFlightDeliveries
) {
    /** Подтверждает команду после сохранения покупки или публикации ошибки в DLQ. */
    @KafkaListener(
        topics = [COMMANDS],
        groupId = "blueprint-purchase-commands",
        containerFactory = "purchaseCommandListenerFactory"
    )
    fun command(
        record: ConsumerRecord<String, KafkaPayload<PurchaseCommand>>,
        consumer: Consumer<*, *>
    ): Mono<Void> = consume(commands, record, consumer)

    /** Подтверждает результат после записи в хранилище или публикации ошибки в DLQ. */
    @KafkaListener(
        topics = [RESULTS],
        groupId = "blueprint-purchase-results",
        containerFactory = "purchaseResultListenerFactory"
    )
    fun result(
        record: ConsumerRecord<String, KafkaPayload<PurchaseResult>>,
        consumer: Consumer<*, *>
    ): Mono<Void> = consume(results, record, consumer)

    private fun <T : Any> consume(
        service: ReactiveChain<KafkaDeliveryContext<T>, DeliveryResult>,
        record: ConsumerRecord<String, KafkaPayload<T>>,
        consumer: Consumer<*, *>
    ): Mono<Void> = activeDeliveries.track(consumer, record) {
        val delivery = Delivery(record.key().orEmpty(), record.value() ?: KafkaPayload.Malformed)
        val correlationId = delivery.eventId.takeIf(kafkaEventKey::matches)
            ?: "${record.topic()}-${record.partition()}-${record.offset()}"
        ExecutionContext(correlationId).propagate(
            service.execute(KafkaDeliveryContext(delivery)).then().timeout(Duration.ofSeconds(15))
                .retryWhen(Retry.fixedDelay(Long.MAX_VALUE, Duration.ofSeconds(1)).doBeforeRetry { retry ->
                    errors.reportRetry(record, retry.totalRetries() + 1, retry.failure())
                })
        )
    }
}

/** По расписанию отправляет результаты, которые остались в outbox. */
internal class PurchaseOutboxWorker(private val chain: ReactiveChain<OutboxDrainContext, String>) {
    /** Отправляет до ста событий за один запуск. */
    @Scheduled(fixedDelayString = "\${blueprint.shop.kafka.relay-delay-ms:100}")
    fun tick(): Mono<Void> = chain.executeStream(OutboxDrainContext(limit = 100)).then()
}

internal val kafkaEventKey = Regex("[a-zA-Z0-9._-]{1,160}")
