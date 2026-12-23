package pers.yurvnick.reactive.blueprint.shop.integration

import pers.yurvnick.reactive.blueprint.core.DeadLetter
import pers.yurvnick.reactive.blueprint.core.ErrorClassification
import pers.yurvnick.reactive.blueprint.core.ErrorKind
import pers.yurvnick.reactive.blueprint.core.ErrorResolver
import pers.yurvnick.reactive.blueprint.core.FailureReport
import pers.yurvnick.reactive.blueprint.core.OutboxEvent
import pers.yurvnick.reactive.blueprint.core.RepairResult
import pers.yurvnick.reactive.blueprint.core.SagaRejected
import pers.yurvnick.reactive.blueprint.core.TaskAccepted
import pers.yurvnick.reactive.blueprint.core.TaskState
import pers.yurvnick.reactive.blueprint.core.TaskStatus
import pers.yurvnick.reactive.blueprint.shop.ShopApplication
import pers.yurvnick.reactive.blueprint.shop.adapter.cassandra.entity.CatalogItemEntity
import pers.yurvnick.reactive.blueprint.shop.adapter.cassandra.entity.ReservationEntity
import pers.yurvnick.reactive.blueprint.shop.adapter.cassandra.entity.ReservationState
import pers.yurvnick.reactive.blueprint.shop.adapter.kafka.COMMANDS
import pers.yurvnick.reactive.blueprint.shop.adapter.kafka.DEAD_LETTERS
import pers.yurvnick.reactive.blueprint.shop.adapter.kafka.RESULTS
import pers.yurvnick.reactive.blueprint.shop.adapter.kafka.KafkaErrorHandler
import pers.yurvnick.reactive.blueprint.shop.adapter.kafka.PurchaseKafkaPublisher
import pers.yurvnick.reactive.blueprint.shop.adapter.postgres.entity.OutboxEntity
import pers.yurvnick.reactive.blueprint.shop.adapter.postgres.entity.PurchaseEntity
import pers.yurvnick.reactive.blueprint.shop.adapter.postgres.entity.PurchaseResultEntity
import pers.yurvnick.reactive.blueprint.shop.adapter.postgres.entity.WalletEntity
import pers.yurvnick.reactive.blueprint.shop.domain.CheckoutState
import pers.yurvnick.reactive.blueprint.shop.domain.Purchase
import pers.yurvnick.reactive.blueprint.shop.domain.CheckoutStatus
import pers.yurvnick.reactive.blueprint.shop.dto.BatchReply
import pers.yurvnick.reactive.blueprint.shop.dto.BatchRequest
import pers.yurvnick.reactive.blueprint.shop.dto.CheckoutCommand
import pers.yurvnick.reactive.blueprint.shop.dto.CheckoutReply
import pers.yurvnick.reactive.blueprint.shop.dto.CheckoutStatusReply
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseCommand
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseReply
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseResult
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseState
import pers.yurvnick.reactive.blueprint.shop.dto.ReconcileReply
import pers.yurvnick.reactive.blueprint.shop.dto.ReconcileRequest
import pers.yurvnick.reactive.blueprint.shop.port.ProductReservations
import pers.yurvnick.reactive.blueprint.shop.port.PurchaseStore
import com.fasterxml.jackson.databind.ObjectMapper
import java.time.Duration
import java.util.UUID
import java.util.concurrent.TimeUnit
import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.kafka.common.serialization.StringSerializer
import org.apache.kafka.common.serialization.ByteArraySerializer
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.dao.DuplicateKeyException
import org.springframework.data.cassandra.core.ReactiveCassandraOperations
import org.springframework.data.r2dbc.core.R2dbcEntityOperations
import org.springframework.data.relational.core.query.Criteria.where
import org.springframework.data.relational.core.query.Query.query
import org.springframework.data.relational.core.query.Update.update
import org.springframework.http.MediaType
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.support.serializer.JsonDeserializer
import org.springframework.core.ParameterizedTypeReference
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean
import org.mockito.ArgumentMatchers.any
import org.mockito.ArgumentMatchers.eq
import org.mockito.Mockito.doAnswer
import org.mockito.Mockito.mockingDetails
import org.springframework.test.annotation.DirtiesContext
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.test.web.reactive.server.WebTestClient
import org.testcontainers.DockerClientFactory
import org.testcontainers.cassandra.CassandraContainer
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.PostgreSQLContainer
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.utility.DockerImageName
import reactor.core.publisher.Mono
import reactor.core.publisher.Sinks
import reactor.test.StepVerifier

/** Проверяет покупку, кэш каталога, резерв и подтверждение сообщений на реальных сервисах. */
@Testcontainers
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@SpringBootTest(classes = [ShopApplication::class], webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class PurchaseIntegrationTest {
    @LocalServerPort private var port: Int = 0

    @Autowired private lateinit var producer: KafkaTemplate<Any, Any>
    @Autowired private lateinit var mapper: ObjectMapper
    @Autowired private lateinit var errors: ErrorResolver
    @MockitoSpyBean private lateinit var kafkaErrors: KafkaErrorHandler
    @MockitoSpyBean private lateinit var kafkaPublisher: PurchaseKafkaPublisher
    @Autowired private lateinit var purchases: R2dbcEntityOperations
    @Autowired private lateinit var cassandraData: ReactiveCassandraOperations
    @Autowired private lateinit var purchaseStore: PurchaseStore
    @Autowired private lateinit var reservations: ProductReservations

    private val http: WebTestClient
        get() = WebTestClient.bindToServer().baseUrl("http://127.0.0.1:$port").build()
    private val timeout = Duration.ofSeconds(5)
    private val taskStatusType = object : ParameterizedTypeReference<TaskStatus<PurchaseReply>>() {}

    @Test
    fun `Kafka доставляет результат покупки, повтор команды не создаёт второе событие`() {
        val key = "integration-inbox"
        val command = PurchaseCommand("kafka-purchase", "book", 2)
        consume(RESULTS, PurchaseResult::class.java).use { client ->
            producer.send(COMMANDS, key, command).get(10, TimeUnit.SECONDS)
            val result = receive(client, "purchase-completed-kafka-purchase")
            assertEquals(Purchase(command.orderId, command.sku, 2, 3000), result.purchase)
            await().atMost(Duration.ofSeconds(15)).untilAsserted {
                http.get().uri("/shop/results/purchase-completed-kafka-purchase").exchange()
                    .expectStatus().isOk.expectBody(PurchaseResult::class.java).isEqualTo(result)
            }

            val repeat = producer.send(COMMANDS, key, command).get(10, TimeUnit.SECONDS).recordMetadata
            awaitCommit("blueprint-purchase-commands", repeat.topic(), repeat.partition(), repeat.offset())
            val resultByKey = query(where("eventId").`is`("purchase-completed-kafka-purchase"))
            assertEquals(1L, checkNotNull(purchases.count(resultByKey, OutboxEntity::class.java).block(timeout)))

            val replay = producer.send(RESULTS, "purchase-completed-kafka-purchase", result)
                .get(10, TimeUnit.SECONDS).recordMetadata
            awaitCommit("blueprint-purchase-results", replay.topic(), replay.partition(), replay.offset())
            assertEquals(1L, checkNotNull(purchases.count(resultByKey, PurchaseResultEntity::class.java).block(timeout)))

            consume(DEAD_LETTERS, DeadLetter::class.java).use { dead ->
                val changed = command.copy(quantity = 3)
                val conflict = producer.send(COMMANDS, key, changed).get(10, TimeUnit.SECONDS).recordMetadata
                val failure = receive(dead, key)
                assertEquals("PURCHASE_INBOX_CONFLICT", failure.code)
                awaitCommit("blueprint-purchase-commands", conflict.topic(), conflict.partition(), conflict.offset())
                http.get().uri("/shop/orders/kafka-purchase").exchange()
                    .expectStatus().isOk.expectBody(Purchase::class.java).isEqualTo(result.purchase)
            }
        }
    }

    @Test
    fun `Kafka подтверждает предметный отказ только после публикации в DLQ`() {
        val key = "invalid-for-dlq"
        val ready = Sinks.one<DeadLetter>()
        val release = Sinks.empty<Void>()
        doAnswer { invocation ->
            val letter = invocation.getArgument<DeadLetter>(0)
            if (letter.eventId != key) return@doAnswer invocation.callRealMethod()
            @Suppress("UNCHECKED_CAST")
            val publication = invocation.callRealMethod() as Mono<Void>
            Mono.defer {
                ready.tryEmitValue(letter)
                release.asMono().then(publication)
            }
        }.`when`(kafkaPublisher).publishDeadLetter(any(DeadLetter::class.java) ?: DeadLetter(key, emptyList()))

        consume(DEAD_LETTERS, DeadLetter::class.java).use { dead ->
            val record = producer.send(COMMANDS, key, PurchaseCommand("invalid-for-dlq", "book", 0))
                .get(10, TimeUnit.SECONDS).recordMetadata
            try {
                assertEquals("PURCHASE_QUANTITY_INVALID", checkNotNull(ready.asMono().block(timeout)).code)
                Admin.create(mapOf("bootstrap.servers" to kafka.bootstrapServers)).use { admin ->
                    assertTrue(committedOffset(admin, "blueprint-purchase-commands",
                        TopicPartition(record.topic(), record.partition())) <= record.offset())
                }
            } finally {
                release.tryEmitEmpty()
            }
            val letter = receive(dead, key)
            assertEquals(key, letter.eventId)
            assertEquals("quantity", letter.violations.single().field)
            awaitCommit("blueprint-purchase-commands", record.topic(), record.partition(), record.offset())
        }
    }

    @Test
    fun `кафка направляет нечитаемый формат в DLQ и продолжает обработку`() {
        val key = "malformed-kafka-wire"
        consume(DEAD_LETTERS, DeadLetter::class.java).use { dead ->
            KafkaProducer(mapOf(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG to kafka.bootstrapServers),
                StringSerializer(), ByteArraySerializer()).use { raw ->
                val record = raw.send(ProducerRecord(COMMANDS, key, byteArrayOf(123))).get(10, TimeUnit.SECONDS)
                assertEquals("PURCHASE_EVENT_INVALID", receive(dead, key).code)
                awaitCommit("blueprint-purchase-commands", record.topic(), record.partition(), record.offset())
            }
        }
    }

    @Test
    fun `HTTP подтверждает покупку, отправляет на ручную проверку и отклоняет неверную команду`() {
        http.post().uri("/shop/orders").contentType(MediaType.APPLICATION_JSON)
            .bodyValue(PurchaseCommand("http-purchase", "book", 3)).exchange()
            .expectStatus().isCreated.expectBody(PurchaseReply::class.java).value { assertEquals(4500L, it.totalMinor) }
        http.post().uri("/shop/orders").contentType(MediaType.APPLICATION_JSON)
            .bodyValue(PurchaseCommand("review-purchase", "camera", 1)).exchange()
            .expectStatus().isOk.expectBody(PurchaseReply::class.java).value { assertEquals(PurchaseState.REVIEW_REQUIRED, it.state) }
        http.get().uri("/shop/orders/review-purchase").exchange().expectStatus().isNotFound
        http.post().uri("/shop/orders").contentType(MediaType.APPLICATION_JSON)
            .bodyValue(PurchaseCommand("invalid-purchase", "book", 0)).exchange()
            .expectStatus().isEqualTo(422).expectBody(FailureReport::class.java).value { assertEquals("PURCHASE_QUANTITY_INVALID", it.code) }
        http.get().uri("/shop/orders/invalid-purchase").exchange().expectStatus().isNotFound
    }

    @Test
    fun asyncPurchaseToKafkaAndDryRun() {
        val orderId = "demo-async-${UUID.randomUUID()}"
        val command = PurchaseCommand(orderId, "book", 2)
        val expectedEvent = PurchaseResult(Purchase(orderId, "book", 2, 3000))
        val eventId = expectedEvent.eventId
        val byEventId = query(where("eventId").`is`(eventId))

        submitAndAwaitPurchase(command, expectedEvent.purchase.totalMinor)

        // Отдельная группа читает событие из Kafka, даже если outbox уже успел его отправить.
        consume(RESULTS, PurchaseResult::class.java).use { client ->
            assertEquals(expectedEvent, receive(client, eventId))
        }
        await().atMost(Duration.ofSeconds(15)).untilAsserted {
            http.get().uri("/shop/results/$eventId").exchange()
                .expectStatus().isOk.expectBody(PurchaseResult::class.java).isEqualTo(expectedEvent)
            val outbox = purchases.selectOne(byEventId, OutboxEntity::class.java).block(timeout)
            assertTrue(outbox?.sent == true, "Outbox должен отметить событие как отправленное")
        }

        val projectionBeforeDryRun = checkNotNull(purchases.selectOne(byEventId, PurchaseResultEntity::class.java).block(timeout))
        reconcile(orderId, dryRun = true, state = RepairResult.MATCHED)
        // Сравниваем всю строку PostgreSQL, включая её ревизию.
        StepVerifier.create(purchases.selectOne(byEventId, PurchaseResultEntity::class.java))
            .expectNext(projectionBeforeDryRun).expectComplete().verify(timeout)
    }

    @Test
    fun asyncPurchaseRecoversFromKafkaOutage() {
        val orderId = "demo-kafka-outage-${UUID.randomUUID()}"
        val command = PurchaseCommand(orderId, "book", 2)
        val expected = PurchaseResult(Purchase(orderId, "book", 2, 3000))
        val eventId = expected.eventId
        val byEventId = query(where("eventId").`is`(eventId))
        val outboxEvent = OutboxEvent(eventId, expected)
        val publicationFailure = Sinks.one<Throwable>()

        // Наблюдаем ошибку реальной отправки, пока Kafka на паузе.
        doAnswer { invocation ->
            @Suppress("UNCHECKED_CAST")
            val publication = invocation.callRealMethod() as Mono<Void>
            publication.doOnError { publicationFailure.tryEmitValue(it) }
        }.`when`(kafkaPublisher).publishResult(eq(outboxEvent) ?: outboxEvent)

        // Relay идёт по порядку, поэтому даём ему отправить записи предыдущих тестов до сбоя.
        val unsent = query(where("sent").`is`(false))
        await().atMost(Duration.ofSeconds(15)).until {
            purchases.count(unsent, OutboxEntity::class.java).block(timeout) == 0L
        }

        val pending = whileContainerPaused(kafka) {
            submitAndAwaitPurchase(command, expected.purchase.totalMinor)
            StepVerifier.create(publicationFailure.asMono()).assertNext { failure ->
                assertEquals(ErrorClassification("KAFKA_TEMPORARILY_UNAVAILABLE", ErrorKind.UNAVAILABLE),
                    errors.classify(failure))
            }.expectComplete().verify(Duration.ofSeconds(15))

            val outbox = checkNotNull(purchases.selectOne(byEventId, OutboxEntity::class.java).block(timeout))
            assertFalse(outbox.sent)
            http.get().uri("/shop/results/$eventId").exchange().expectStatus().isNotFound
            outbox
        }

        val received = consume(RESULTS, PurchaseResult::class.java).use { client -> receive(client, eventId) }
        assertEquals(expected, received)
        await().atMost(Duration.ofSeconds(15)).untilAsserted {
            assertEquals(pending.copy(sent = true), purchases.selectOne(byEventId, OutboxEntity::class.java).block(timeout))
            http.get().uri("/shop/results/$eventId").exchange()
                .expectStatus().isOk.expectBody(PurchaseResult::class.java).isEqualTo(expected)
        }

        val projection = checkNotNull(purchases.selectOne(byEventId, PurchaseResultEntity::class.java).block(timeout))
        val replay = producer.send(RESULTS, eventId, received).get(10, TimeUnit.SECONDS).recordMetadata
        awaitCommit("blueprint-purchase-results", replay.topic(), replay.partition(), replay.offset())
        val byOrderId = query(where("orderId").`is`(orderId))
        StepVerifier.create(purchases.select(byOrderId, PurchaseResultEntity::class.java))
            .expectNext(projection).expectComplete().verify(timeout)
    }

    @Test
    fun outboxRepublishesAfterMarkSentFailure() {
        val orderId = "$MARK_FAILURE_ORDER_PREFIX${UUID.randomUUID()}"
        val command = PurchaseCommand(orderId, "book", 2)
        val expected = PurchaseResult(Purchase(orderId, "book", 2, 3000))
        val eventId = expected.eventId
        val byEventId = query(where("eventId").`is`(eventId))
        val projection = PurchaseResultEntity(eventId, orderId, command.sku, command.quantity, expected.purchase.totalMinor)
        val resultsGroup = "blueprint-purchase-results"

        consume(RESULTS, PurchaseResult::class.java).use { client ->
            val partition = whileOutboxMarkingFails {
                submitAndAwaitPurchase(command, expected.purchase.totalMinor)
                val first = receiveRecord(client, eventId)
                assertEquals(expected, first.value())
                awaitCommit(resultsGroup, first.topic(), first.partition(), first.offset())
                assertEquals(projection, purchases.selectOne(byEventId, PurchaseResultEntity::class.java).block(timeout))
                assertFalse(checkNotNull(purchases.selectOne(byEventId, OutboxEntity::class.java).block(timeout)).sent)

                // Один poll мог загрузить обе записи. Продолжаем чтение сразу после первого смещения.
                val deliveryPartition = TopicPartition(first.topic(), first.partition())
                client.seek(deliveryPartition, first.offset() + 1)
                val repeated = receiveRecord(client, first.key())
                assertEquals(first.partition(), repeated.partition())
                assertTrue(repeated.offset() > first.offset())
                assertEquals(first.value(), repeated.value())
                deliveryPartition
            }

            await().atMost(Duration.ofSeconds(15)).until {
                purchases.selectOne(byEventId, OutboxEntity::class.java).block(timeout)?.sent == true
            }
            val lastOffset = client.endOffsets(listOf(partition), timeout).getValue(partition) - 1
            awaitCommit(resultsGroup, partition.topic(), partition.partition(), lastOffset)
            val byOrderId = query(where("orderId").`is`(orderId))
            StepVerifier.create(purchases.select(byOrderId, PurchaseResultEntity::class.java))
                .expectNext(projection).expectComplete().verify(timeout)
        }
    }

    @Test
    fun `Redis отдаёт кэшированную цену до истечения TTL а затем загружает свежую из Cassandra`() {
        val sku = "redis-cache-book"
        val cacheKey = "shop:catalog:v1:$sku"
        cassandraData.insert(CatalogItemEntity(sku, 1200, false)).block(timeout)
        assertEquals("-2", redisCommand("PTTL", cacheKey))

        submitPurchase(PurchaseCommand("redis-cache-first", sku, 2))
            .expectStatus().isCreated.expectBody(PurchaseReply::class.java).value { reply ->
                assertEquals(2400L, reply.totalMinor)
            }
        assertTrue(redisCommand("PTTL", cacheKey).toLong() in 1..Duration.ofSeconds(30).toMillis())

        cassandraData.insert(CatalogItemEntity(sku, 1900, false)).block(timeout)
        submitPurchase(PurchaseCommand("redis-cache-second", sku, 2))
            .expectStatus().isCreated.expectBody(PurchaseReply::class.java).value { reply ->
                assertEquals(2400L, reply.totalMinor)
            }

        assertEquals("1", redisCommand("PEXPIRE", cacheKey, "1"))
        await().atMost(Duration.ofSeconds(5)).until { redisCommand("PTTL", cacheKey) == "-2" }
        submitPurchase(PurchaseCommand("redis-cache-after-expiry", sku, 2))
            .expectStatus().isCreated.expectBody(PurchaseReply::class.java).value { reply ->
                assertEquals(3800L, reply.totalMinor)
            }
    }

    @Test
    fun `HTTP возвращает 503 с кодом Redis при недоступном кэше`() {
        val command = PurchaseCommand("redis-http-unavailable", "book", 1)
        whileContainerPaused(redis) {
            submitPurchase(command)
                .expectStatus().isEqualTo(503)
                .expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON)
                .expectHeader().exists("X-Correlation-Id")
                .expectBody(FailureReport::class.java).value { failure ->
                    assertEquals("REDIS_TEMPORARILY_UNAVAILABLE", failure.code)
                    assertTrue(failure.frames.any { it.operation == "load-catalog" })
                }
            StepVerifier.create(purchaseStore.find(command.orderId)).expectComplete().verify(timeout)
        }
        submitPurchase(command).expectStatus().isCreated
    }

    @Test
    fun `Kafka повторяет запись без ack при сбое Redis и подтверждает её после восстановления`() {
        val group = "blueprint-purchase-commands"
        val key = "redis-retry-event"
        val command = PurchaseCommand("redis-retry-order", "book", 1)
        val purchase = Purchase(command.orderId, command.sku, command.quantity, 1500)
        consume(DEAD_LETTERS, DeadLetter::class.java).use { dlq ->
            await().pollInSameThread().atMost(Duration.ofSeconds(10)).until {
                dlq.poll(Duration.ofMillis(200))
                dlq.assignment().isNotEmpty()
            }
            val record = whileContainerPaused(redis) {
                val metadata = producer.send(COMMANDS, 0, key, command)
                    .get(10, TimeUnit.SECONDS).recordMetadata
                val unavailable = ErrorClassification("REDIS_TEMPORARILY_UNAVAILABLE", ErrorKind.UNAVAILABLE)
                await().atMost(Duration.ofSeconds(15)).until {
                    mockingDetails(kafkaErrors).invocations.count { call ->
                        call.method.name == "reportRetry" &&
                            (call.arguments[0] as? ConsumerRecord<*, *>)?.key() == key &&
                            errors.classify(call.arguments[2] as Throwable) == unavailable
                    } >= 2
                }

                Admin.create(mapOf("bootstrap.servers" to kafka.bootstrapServers)).use { admin ->
                    val partition = TopicPartition(metadata.topic(), metadata.partition())
                    assertTrue(committedOffset(admin, group, partition) <= metadata.offset())
                }
                StepVerifier.create(purchaseStore.find(command.orderId)).expectComplete().verify(timeout)
                StepVerifier.create(purchaseStore.findByInbox(key)).expectComplete().verify(timeout)
                assertTrue(dlq.poll(Duration.ofMillis(500)).none { it.key() == key })
                metadata
            }

            awaitCommit(group, record.topic(), record.partition(), record.offset())
            StepVerifier.create(purchaseStore.findByInbox(key)).expectNext(purchase).expectComplete().verify(timeout)
            val event = query(where("eventId").`is`(PurchaseResult(purchase).eventId))
            StepVerifier.create(purchases.count(event, OutboxEntity::class.java))
                .expectNext(1L).expectComplete().verify(timeout)
        }
    }

    @Test
    fun `асинхронное задание сохраняет предметную ошибку после ответа 202`() {
        val response = http.post().uri("/shop/orders/async").contentType(MediaType.APPLICATION_JSON)
            .bodyValue(PurchaseCommand("async-missing", "absent-book", 1)).exchange()
            .expectStatus().isAccepted.expectBody().returnResult()

        val status = checkNotNull(response.responseHeaders.location).path
        await().atMost(Duration.ofSeconds(15)).untilAsserted {
            http.get().uri("$status/await").exchange().expectStatus().isOk.expectBody(taskStatusType).value { body ->
                assertEquals(TaskState.FAILED, body.state)
                val failure = checkNotNull(body.failure)
                assertEquals("sku", failure.violations.single().field)
                assertTrue(failure.frames.isNotEmpty())
            }
        }
    }

    @Test
    fun `при ошибке записи outbox PostgreSQL откатывает покупку и inbox`() {
        val originalId = "postgres-inbox-rollback"
        val purchase = Purchase("postgres-rollback", "book", 1, 1500)
        val eventId = PurchaseResult(purchase).eventId
        purchases.insert(PurchaseEntity("fixture-order", "book", 1, 1500)).block(timeout)
        // Занимаем ключ события записью для другого заказа, чтобы проверить откат всей транзакции.
        purchases.insert(OutboxEntity(eventId, "fixture-order", sent = true)).block(timeout)

        StepVerifier.create(purchaseStore.complete(purchase, originalId))
            .expectErrorSatisfies { failure ->
                assertTrue(failure is DuplicateKeyException)
                assertEquals(ErrorClassification("POSTGRES_FAILED", ErrorKind.INTERNAL), errors.classify(failure))
            }.verify(timeout)
        StepVerifier.create(purchaseStore.find(purchase.orderId)).verifyComplete()
        StepVerifier.create(purchaseStore.findByInbox(originalId)).verifyComplete()

        purchases.delete(query(where("eventId").`is`(eventId)), OutboxEntity::class.java).block(timeout)
        StepVerifier.create(purchaseStore.complete(purchase, originalId))
            .expectNextMatches { it.applied && it.purchase == purchase }.verifyComplete()
    }

    @Test
    fun `повтор Kafka сохраняет порядок в своей партиции и не задерживает соседнюю`() {
        val purchase = Purchase("kafka-outbox-rollback", "book", 1, 1500)
        val eventId = PurchaseResult(purchase).eventId
        val fixtureOrder = "kafka-outbox-fixture"
        val conflictingRow = query(where("eventId").`is`(eventId).and("orderId").`is`(fixtureOrder))
        purchases.insert(PurchaseEntity(fixtureOrder, "book", 1, 1500)).block(timeout)
        purchases.insert(OutboxEntity(eventId, fixtureOrder, sent = true)).block(timeout)

        try {
            val record = producer.send(COMMANDS, 0, OUTBOX_RETRY_KEY, PurchaseCommand(purchase.orderId, "book", 1))
                .get(10, TimeUnit.SECONDS).recordMetadata
            val nextOrder = "kafka-after-retry"
            val next = producer.send(COMMANDS, 0, nextOrder, PurchaseCommand(nextOrder, "book", 2))
                .get(10, TimeUnit.SECONDS).recordMetadata
            await().atMost(Duration.ofSeconds(15)).until {
                mockingDetails(kafkaErrors).invocations.count { call ->
                    call.method.name == "reportRetry" && (call.arguments[0] as? ConsumerRecord<*, *>)?.key() == OUTBOX_RETRY_KEY &&
                        generateSequence(call.arguments[2] as Throwable) { it.cause }.any { it is DuplicateKeyException }
                } >= 2
            }

            val group = "blueprint-purchase-commands"
            val independentOrder = Purchase("kafka-other-partition", "book", 3, 4500)
            val independent = producer.send(COMMANDS, 1, independentOrder.orderId,
                PurchaseCommand(independentOrder.orderId, independentOrder.sku, independentOrder.quantity))
                .get(10, TimeUnit.SECONDS).recordMetadata
            awaitCommit(group, independent.topic(), independent.partition(), independent.offset())
            StepVerifier.create(purchaseStore.find(independentOrder.orderId))
                .expectNext(independentOrder).expectComplete().verify(timeout)

            Admin.create(mapOf("bootstrap.servers" to kafka.bootstrapServers)).use { admin ->
                assertTrue(committedOffset(admin, group, TopicPartition(record.topic(), record.partition())) <= record.offset())
            }
            StepVerifier.create(purchaseStore.find(purchase.orderId)).expectComplete().verify(timeout)
            StepVerifier.create(purchaseStore.findByInbox(OUTBOX_RETRY_KEY)).expectComplete().verify(timeout)
            StepVerifier.create(purchaseStore.find(nextOrder)).expectComplete().verify(timeout)

            purchases.delete(conflictingRow, OutboxEntity::class.java).block(timeout)
            awaitCommit(group, next.topic(), next.partition(), next.offset())
            StepVerifier.create(purchaseStore.findByInbox(OUTBOX_RETRY_KEY))
                .expectNext(purchase).expectComplete().verify(timeout)
            assertTrue(outboxSequence(eventId) < outboxSequence("purchase-completed-$nextOrder"))
        } finally {
            purchases.delete(conflictingRow, OutboxEntity::class.java).block(timeout)
        }
    }

    @Test
    fun `конкурирующие записи inbox оформляют покупку один раз`() {
        val purchase = Purchase("concurrent-purchase", "book", 1, 1500)
        val inboxId = "concurrent-inbox"
        val writes = Mono.zip(
            purchaseStore.complete(purchase, inboxId),
            purchaseStore.complete(purchase, inboxId)
        )

        StepVerifier.create(writes).assertNext { result ->
            val first = result.t1
            val second = result.t2
            assertEquals(purchase, first.purchase)
            assertEquals(purchase, second.purchase)
            assertEquals(setOf(true, false), setOf(first.applied, second.applied))
        }.expectComplete().verify(timeout)

        val alias = "concurrent-inbox-alias"
        StepVerifier.create(purchaseStore.complete(purchase, alias))
            .expectNextMatches { !it.applied && it.purchase == purchase }.expectComplete().verify(timeout)
        StepVerifier.create(purchaseStore.findByInbox(alias)).expectNext(purchase).expectComplete().verify(timeout)
        val event = query(where("eventId").`is`(PurchaseResult(purchase).eventId))
        assertEquals(1L, checkNotNull(purchases.count(event, OutboxEntity::class.java).block(timeout)))
    }

    @Test
    fun `пакет возвращает частичный результат по строкам`() {
        http.post().uri("/shop/orders/batch").contentType(MediaType.APPLICATION_JSON)
            .bodyValue(BatchRequest(listOf(
                PurchaseCommand("batch-book", "book", 1),
                PurchaseCommand("batch-invalid", "book", 0),
                PurchaseCommand("batch-camera", "camera", 1)
            ))).exchange().expectStatus().isOk.expectBody(BatchReply::class.java).value { reply ->
                assertEquals(1, reply.accepted)
                assertEquals(1, reply.review)
                assertEquals("2", reply.rejected.single().operation)
            }
    }

    @Test
    fun `пробная сверка сохраняет отсутствие проекции и прежние данные устаревшей строки`() {
        val order = PurchaseEntity("repair-order", "book", 3, 4500)
        val eventId = "purchase-completed-${order.orderId}"
        val resultByKey = query(where("eventId").`is`(eventId))
        purchases.insert(order).block(timeout)

        reconcile(order.orderId, dryRun = true, state = RepairResult.DIFF_FOUND)
        StepVerifier.create(purchases.selectOne(resultByKey, PurchaseResultEntity::class.java))
            .expectComplete().verify(timeout)
        reconcile(order.orderId, dryRun = false, state = RepairResult.REPAIRED)
        reconcile(order.orderId, dryRun = true, state = RepairResult.MATCHED)

        purchases.update(resultByKey, update("totalMinor", 9L), PurchaseResultEntity::class.java).block(timeout)
        val stale = checkNotNull(purchases.selectOne(resultByKey, PurchaseResultEntity::class.java).block(timeout))
        assertEquals(9L, stale.totalMinor)
        reconcile(order.orderId, dryRun = true, state = RepairResult.DIFF_FOUND)
        StepVerifier.create(purchases.selectOne(resultByKey, PurchaseResultEntity::class.java))
            .expectNext(stale).expectComplete().verify(timeout)

        reconcile(order.orderId, dryRun = false, state = RepairResult.REPAIRED)
        StepVerifier.create(purchases.selectOne(resultByKey, PurchaseResultEntity::class.java))
            .expectNext(stale.copy(totalMinor = order.totalMinor, revision = stale.revision + 1))
            .expectComplete().verify(timeout)
        http.get().uri("/shop/results/$eventId").exchange()
            .expectStatus().isOk.expectBody(PurchaseResult::class.java)
            .value { assertEquals(order.totalMinor, it.purchase.totalMinor) }
    }

    @Test
    fun `при отказе кошелька оплата снимает резерв в Cassandra`() {
        listOf("checkout-paid", "checkout-poor").forEach { order ->
            http.post().uri("/shop/orders").contentType(MediaType.APPLICATION_JSON)
                .bodyValue(PurchaseCommand(order, "book", 1)).exchange().expectStatus().isCreated
        }
        purchases.insert(WalletEntity("funded-wallet", 3000))
            .then(purchases.insert(WalletEntity("empty-wallet", 0))).block(timeout)

        http.post().uri("/shop/checkout").contentType(MediaType.APPLICATION_JSON)
            .bodyValue(CheckoutCommand("checkout-paid", "funded-wallet")).exchange()
            .expectStatus().isOk.expectBody(CheckoutReply::class.java).isEqualTo(CheckoutReply("checkout-paid", CheckoutStatus.PAID))
        http.get().uri("/shop/checkout/checkout-paid").exchange()
            .expectStatus().isOk.expectBody(CheckoutStatusReply::class.java).isEqualTo(CheckoutStatusReply("checkout-paid", CheckoutStatus.PAID))

        http.post().uri("/shop/checkout").contentType(MediaType.APPLICATION_JSON)
            .bodyValue(CheckoutCommand("checkout-poor", "empty-wallet")).exchange()
            .expectStatus().isEqualTo(409).expectBody(CheckoutReply::class.java).value {
                assertEquals(CheckoutStatus.COMPENSATED, it.status)
                assertEquals("WALLET_FUNDS_INSUFFICIENT", it.failure?.code)
            }
        assertEquals(ReservationState.RELEASED, reservation("checkout-poor").state)
        val wallet = purchases.selectOne(query(where("walletId").`is`("funded-wallet")), WalletEntity::class.java)
            .block(timeout)
        assertEquals(1500L, checkNotNull(wallet).availableMinor)
    }

    @Test
    fun `Cassandra принимает повтор резерва и его снятия, но отклоняет изменение состава`() {
        val checkout = CheckoutState("retry-reservation", "unused-wallet", "book", 2, 3000)

        StepVerifier.create(reservations.reserve(checkout).then(reservations.reserve(checkout)))
            .expectComplete().verify(timeout)
        assertEquals(ReservationEntity(checkout.orderId, "book", 2, ReservationState.RESERVED),
            reservation(checkout.orderId))

        StepVerifier.create(reservations.reserve(checkout.copy(quantity = 3)))
            .expectErrorMatches { it is SagaRejected && it.code == "RESERVATION_CONFLICT" }.verify(timeout)

        StepVerifier.create(reservations.release(checkout).then(reservations.release(checkout)))
            .expectComplete().verify(timeout)
        assertEquals(ReservationEntity(checkout.orderId, "book", 2, ReservationState.RELEASED),
            reservation(checkout.orderId))
    }

    private fun outboxSequence(eventId: String): Long = checkNotNull(
        purchases.selectOne(query(where("eventId").`is`(eventId)), OutboxEntity::class.java).block(timeout)?.sequenceNo
    )

    private fun submitPurchase(command: PurchaseCommand) =
        http.post().uri("/shop/orders").contentType(MediaType.APPLICATION_JSON).bodyValue(command).exchange()

    private fun submitAndAwaitPurchase(command: PurchaseCommand, totalMinor: Long) {
        val response = http.post().uri("/shop/orders/async").contentType(MediaType.APPLICATION_JSON)
            .bodyValue(command).exchange()
            .expectStatus().isAccepted.expectHeader().exists("Location")
            .expectBody(TaskAccepted::class.java).returnResult()
        val accepted = checkNotNull(response.responseBody)
        val statusPath = checkNotNull(response.responseHeaders.location).path
        assertEquals("/shop/tasks/${accepted.id}", statusPath)
        assertEquals(accepted.statusUrl, statusPath)

        await().atMost(Duration.ofSeconds(15)).untilAsserted {
            http.get().uri("$statusPath/await").exchange()
                .expectStatus().isOk.expectBody(taskStatusType).value { status ->
                    assertEquals(TaskState.SUCCEEDED, status.state)
                    assertEquals(PurchaseReply(command.orderId, PurchaseState.CONFIRMED, totalMinor, applied = true), status.result)
                }
        }
    }

    private fun redisCommand(vararg arguments: String): String {
        val result = redis.execInContainer("redis-cli", *arguments)
        assertEquals(0, result.exitCode, result.stderr)
        return result.stdout.trim()
    }

    private fun <T> whileContainerPaused(container: GenericContainer<*>, action: () -> T): T {
        val docker = DockerClientFactory.instance().client()
        docker.pauseContainerCmd(container.containerId).exec()
        return try {
            action()
        } finally {
            docker.unpauseContainerCmd(container.containerId).exec()
        }
    }

    private fun <T> whileOutboxMarkingFails(action: () -> T): T {
        val database = purchases.databaseClient
        database.sql(
            """
            ALTER TABLE shop_outbox ADD CONSTRAINT test_reject_outbox_mark
            CHECK (NOT sent OR order_id NOT LIKE '${MARK_FAILURE_ORDER_PREFIX}%') NOT VALID
            """.trimIndent()
        ).then().block(timeout)
        return try {
            action()
        } finally {
            database.sql("ALTER TABLE shop_outbox DROP CONSTRAINT test_reject_outbox_mark").then().block(timeout)
        }
    }

    private fun reservation(orderId: String): ReservationEntity = checkNotNull(
        cassandraData.selectOneById(orderId, ReservationEntity::class.java).block(timeout)
    )

    private fun reconcile(orderId: String, dryRun: Boolean, state: RepairResult) {
        http.post().uri("/shop/results/reconcile").contentType(MediaType.APPLICATION_JSON)
            .bodyValue(ReconcileRequest(orderId, dryRun)).exchange()
            .expectStatus().isOk.expectBody(ReconcileReply::class.java).isEqualTo(ReconcileReply(state))
    }

    private fun <T : Any> consume(topic: String, type: Class<T>): KafkaConsumer<String, T> {
        val props = mapOf(
            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG to kafka.bootstrapServers,
            ConsumerConfig.GROUP_ID_CONFIG to "shop-check-${UUID.randomUUID()}",
            ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG to false,
            ConsumerConfig.AUTO_OFFSET_RESET_CONFIG to "earliest"
        )
        return KafkaConsumer(props, StringDeserializer(), JsonDeserializer(type, mapper, false)).also { it.subscribe(listOf(topic)) }
    }

    private fun <T : Any> receive(client: KafkaConsumer<String, T>, key: String): T =
        receiveRecord(client, key).value()

    private fun <T : Any> receiveRecord(client: KafkaConsumer<String, T>, key: String): ConsumerRecord<String, T> {
        val deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos()
        while (System.nanoTime() < deadline) {
            client.poll(Duration.ofMillis(200)).firstOrNull { it.key() == key }?.let { return it }
        }
        error("Сообщение $key не получено")
    }

    private fun awaitCommit(group: String, topic: String, partition: Int, offset: Long) {
        Admin.create(mapOf("bootstrap.servers" to kafka.bootstrapServers)).use { admin ->
            await().atMost(Duration.ofSeconds(15)).until {
                committedOffset(admin, group, TopicPartition(topic, partition)) > offset
            }
        }
    }

    private fun committedOffset(admin: Admin, group: String, partition: TopicPartition): Long =
        admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()
            .get(5, TimeUnit.SECONDS)[partition]?.offset() ?: 0L

    companion object {
        private const val MARK_FAILURE_ORDER_PREFIX = "demo-mark-sent-"
        private const val OUTBOX_RETRY_KEY = "kafka-outbox-retry-record"

        @Container
        @JvmField
        val postgres = PostgreSQLContainer<Nothing>(DockerImageName.parse("postgres:17-alpine"))

        @Container
        @JvmField
        val cassandra = CassandraContainer(DockerImageName.parse("cassandra:5.0")).apply {
            withInitScript("schema.cql")
            withStartupTimeout(Duration.ofMinutes(3))
        }

        @Container
        @JvmField
        val kafka = KafkaContainer(DockerImageName.parse("apache/kafka:3.9.1"))

        @Container
        @JvmField
        val redis = RedisContainer().withExposedPorts(6379)

        @DynamicPropertySource
        @JvmStatic
        fun containers(registry: DynamicPropertyRegistry) {
            registry.add("spring.r2dbc.url") {
                "r2dbc:postgresql://${postgres.host}:${postgres.firstMappedPort}/${postgres.databaseName}"
            }
            registry.add("spring.r2dbc.username", postgres::getUsername)
            registry.add("spring.r2dbc.password", postgres::getPassword)
            registry.add("spring.cassandra.contact-points") {
                "${cassandra.host}:${cassandra.firstMappedPort}"
            }
            registry.add("spring.cassandra.local-datacenter", cassandra::getLocalDatacenter)
            registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers)
            registry.add("spring.kafka.producer.properties[request.timeout.ms]") { "2000" }
            registry.add("spring.kafka.producer.properties[delivery.timeout.ms]") { "5000" }
            registry.add("spring.kafka.producer.properties[max.block.ms]") { "5000" }
            registry.add("spring.data.redis.host", redis::getHost)
            registry.add("spring.data.redis.port", redis::getFirstMappedPort)
            registry.add("spring.data.redis.connect-timeout") { "1s" }
            registry.add("spring.data.redis.timeout") { "1s" }
            registry.add("blueprint.shop.cache.catalog-ttl") { "30s" }
        }
    }

    class RedisContainer : GenericContainer<RedisContainer>(DockerImageName.parse("redis:7.4-alpine"))
}
