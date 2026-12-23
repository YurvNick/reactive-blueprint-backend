package pers.yurvnick.reactive.blueprint.core

/**
 * Команда отклонена по бизнес-правилу. Повтор с теми же данными не устранит причину отказа.
 * HTTP и Kafka используют этот тип для выбора ответа или маршрута доставки.
 *
 * @property code Постоянный код отказа, который можно показать клиенту.
 */
open class InvalidCommand(override val code: String) : RuntimeException(code), CodedFailure

/**
 * Команда противоречит сохранённым данным. Например, запрос пытается изменить уже закрытый заказ.
 * HTTP отвечает 409, а Kafka обрабатывает такой конфликт как постоянный отказ.
 */
class StateConflict(code: String) : InvalidCommand(code)

/**
 * Адаптер временно недоступен. HTTP может вернуть 503, а обработчик Kafka — оставить сообщение
 * для повторной доставки. Исходное исключение доступно в журнале приложения.
 *
 * @property code Код причины, который можно показать клиенту.
 */
open class OperationUnavailable(override val code: String, cause: Throwable) : RuntimeException(code, cause),
    CodedFailure

/**
 * Общий отчёт об ошибке для HTTP и Kafka. Клиенту доступны код причины, результаты проверок
 * и имена операций. Подробности драйвера и значения полей остаются внутри приложения.
 *
 * @property code Код причины или первой диагностической отметки.
 * @property frames Отметки от места сбоя до выхода из цепочки.
 * @property violations Нарушения отдельных правил валидации.
 */
data class FailureReport(
    val code: String,
    val frames: List<ErrorFrame> = emptyList(),
    val violations: List<Violation> = emptyList()
) {
    /** Формирует отчёт для передачи через HTTP или Kafka. */
    companion object {
        /**
         * Извлекает код причины, нарушения полей и отметки цепочки. Подставляет [fallbackCode],
         * если по типу исключения и диагностическим отметкам код определить нельзя.
         */
        fun from(error: Throwable, fallbackCode: String = "OPERATION_FAILED"): FailureReport {
            val cause = originalCause(error)
            val frames = (error as? FlowFailure)?.frames.orEmpty()
            return FailureReport(
                code = (cause as? CodedFailure)?.code ?: frames.firstOrNull()?.code ?: fallbackCode,
                frames = frames,
                violations = (cause as? ValidationFailure)?.violations.orEmpty()
            )
        }

        /**
         * Находит исходное исключение. Его тип нужен, чтобы выбрать HTTP-статус или решить,
         * допустима ли повторная доставка Kafka.
         */
        fun originalCause(error: Throwable): Throwable {
            var cause = error
            while (cause is FlowFailure && cause.cause != null) {
                cause = checkNotNull(cause.cause)
            }
            return cause
        }
    }
}
