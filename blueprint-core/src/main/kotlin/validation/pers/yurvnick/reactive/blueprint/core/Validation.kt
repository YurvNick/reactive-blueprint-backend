package pers.yurvnick.reactive.blueprint.core

/**
 * Описание одного нарушения, которое можно показать клиенту. Имя поля, код и текст правила
 * помогают исправить запрос, не раскрывая переданное значение.
 *
 * @property field Имя поля в контракте.
 * @property code Код нарушения для программной обработки.
 * @property message Подсказка, как исправить запрос. Её можно передать клиенту или сохранить в DLQ.
 */
data class Violation(val field: String, val code: String, val message: String)

/**
 * Проверяет одно правило обычным вызовом Kotlin. Такой валидатор удобно использовать для разных
 * входных сценариев и проверять в модульных тестах без Spring и Reactor.
 */
fun interface Validator<in T> {
    /** Возвращает нарушение или `null`, если [input] соответствует правилу. */
    fun validate(input: T): Violation?
}

/**
 * Собирает нарушения за один проход. Клиент получает все замечания сразу, а цепочка
 * останавливается до выполнения необратимых действий.
 */
class Validation<T>(validators: List<Validator<T>>) {
    private val validators = validators.toList()

    /**
     * Вызывает валидаторы по порядку. Если правила нарушены, собирает результаты в [ValidationFailure].
     * Если во время проверки возникло техническое исключение, передаёт его вызывающему.
     *
     * @throws ValidationFailure Если нарушено хотя бы одно правило.
     */
    fun requireValid(input: T) {
        val violations = validators.mapNotNull { it.validate(input) }
        if (violations.isNotEmpty()) throw ValidationFailure(violations)
    }
}

/**
 * Отказ с перечнем нарушений. Общий тип позволяет передать одинаковое описание в HTTP 422
 * и в Kafka DLQ. Правила остаются в валидаторах.
 *
 * @property violations Нарушения в порядке запуска валидаторов.
 */
class ValidationFailure(violations: List<Violation>) :
    InvalidCommand(violations.singleOrNull()?.code ?: "VALIDATION_FAILED") {

    /** Копия списка нарушений для ответа клиенту и журнала. */
    val violations: List<Violation> = violations.toList()

    init {
        require(violations.isNotEmpty()) { "Отказ валидации должен содержать нарушение" }
    }
}
