package pers.yurvnick.reactive.blueprint.core

/**
 * Определяет, как обработчики отвечают на ошибку. Используйте один вид ошибки для всех входов
 * в приложение, чтобы HTTP и Kafka одинаково трактовали отказ или сбой зависимости.
 *
 * @property deadLetter Допустимо перенести исходное сообщение в DLQ после постоянного отказа.
 */
enum class ErrorKind(val deadLetter: Boolean) {
    /** Некорректный формат или состав входных данных. */
    BAD_INPUT(true),

    /** Нарушено предметное правило. */
    REJECTED(true),

    /** Команда противоречит текущему состоянию данных. */
    CONFLICT(true),

    /** Зависимость временно недоступна. */
    UNAVAILABLE(false),

    /** Технический сбой без подтверждённого предметного отказа. */
    INTERNAL(false)
}

/**
 * Стабильное описание исходной причины для HTTP, DLQ и журнала. Оно позволяет дать сбою
 * адаптера свой код и сохранить диагностические отметки, добавленные при выполнении цепочки.
 *
 * @property code Постоянный код причины без исходных данных или деталей исключения.
 * @property kind Вид ошибки, по которому обработчики принимают решение.
 */
data class ErrorClassification(val code: String, val kind: ErrorKind) {
    /** Подставляет код причины в отчёт, сохраняя отметки шагов и нарушения полей. */
    fun report(error: Throwable): FailureReport = FailureReport.from(error).copy(code = code)
}

/**
 * Правило распознавания ошибок. Реализуйте его для исключения своего приложения или адаптера,
 * если оба транспорта должны одинаково распознать причину и выбрать способ обработки.
 */
fun interface ErrorClassifier {
    /** Возвращает описание известной причины или `null`, чтобы проверка перешла к следующему правилу. */
    fun classify(error: Throwable): ErrorClassification?
}

/**
 * Общий выбор причины для REST и Kafka. Предметные исключения из ядра уже содержат код,
 * поэтому дополнительные правила нужны для собственных исключений и ошибок зависимостей.
 *
 * @param classifiers Правила в порядке применения. Выбирается первое совпадение.
 */
class ErrorResolver(classifiers: List<ErrorClassifier> = emptyList()) {
    private val classifiers = classifiers.toList()

    /** Передаёт правилам исходное исключение без отметок цепочки. Неизвестная причина даёт `null`. */
    fun classify(error: Throwable): ErrorClassification? {
        val cause = FailureReport.originalCause(error)
        return when (cause) {
            is StateConflict -> ErrorClassification(cause.code, ErrorKind.CONFLICT)
            is InvalidCommand -> ErrorClassification(cause.code, ErrorKind.REJECTED)
            is OperationUnavailable -> ErrorClassification(cause.code, ErrorKind.UNAVAILABLE)
            else -> classifiers.firstNotNullOfOrNull { it.classify(cause) }
        }
    }
}
