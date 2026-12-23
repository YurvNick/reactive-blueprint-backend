package pers.yurvnick.reactive.blueprint.shop.adapter.kafka

import org.apache.kafka.clients.consumer.ConsumerRecord
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Component
import pers.yurvnick.reactive.blueprint.core.ErrorResolver
import pers.yurvnick.reactive.blueprint.core.FailureReport
import pers.yurvnick.reactive.blueprint.core.FlowFailure

/**
 * Граница ошибок Kafka. Отделяет неисправимые команды от сбоев чтения, коммита и
 * публикации. Так ошибка транспорта не превращается в подтверждение потерянного сообщения.
 */
@Component
internal class KafkaErrorHandler(private val resolver: ErrorResolver) {
    /** Формирует общий отчёт для постоянного отказа. Сбои зависимостей остаются у текущего потребителя. */
    fun deadLetterReport(failure: FlowFailure): FailureReport? =
        resolver.classify(failure)?.takeIf { it.kind.deadLetter }?.report(failure)

    /** Записывает факт повтора с координатами неподтверждённой записи. */
    fun reportRetry(record: ConsumerRecord<*, *>, failedAttempts: Long, failure: Throwable) {
        val key = record.key()?.toString()?.takeIf(kafkaEventKey::matches)
        val code = resolver.classify(failure)?.code ?: FailureReport.from(failure, "KAFKA_PROCESSING_FAILED").code
        logger.warn(
            "Kafka {}-{} offset={} key={} повтор {} code={}",
            record.topic(), record.partition(), record.offset(), key, failedAttempts, code, failure
        )
    }

    private companion object {
        val logger = LoggerFactory.getLogger(KafkaErrorHandler::class.java)
    }
}
