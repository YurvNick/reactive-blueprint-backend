package pers.yurvnick.reactive.blueprint.core

import org.slf4j.LoggerFactory
import org.springframework.http.HttpStatus
import org.springframework.http.HttpStatusCode
import org.springframework.http.MediaType
import org.springframework.http.ProblemDetail
import org.springframework.web.reactive.function.server.ServerResponse
import org.springframework.web.server.ResponseStatusException
import org.springframework.web.server.ServerWebInputException
import reactor.core.publisher.Mono

/**
 * Преобразует ошибки разных маршрутов в один формат HTTP-ответа. Клиент получает код причины,
 * сведения о неверных полях и идентификатор запроса. Для общих ошибок REST и Kafka использует
 * [ErrorResolver], чтобы одно правило распознавания работало на обеих границах приложения.
 */
class RestErrorHandler private constructor(
    private val resolver: ErrorResolver,
    private val unavailableCode: ((Throwable) -> String?)?
) {
    /** Создаёт обработчик со стандартными предметными ошибками. */
    constructor() : this(ErrorResolver())

    /** Подключает общие правила распознавания ошибок, например правила зависимостей и приложения. */
    constructor(resolver: ErrorResolver) : this(resolver, null)

    /** Подключает специальный код недоступности для существующих HTTP-маршрутов. */
    constructor(unavailableCode: (Throwable) -> String?) : this(ErrorResolver(), unavailableCode)

    /**
     * Формирует [ProblemDetail] по типу исходного исключения. Диагностические отметки помогают
     * найти место сбоя и не влияют на выбор HTTP-статуса.
     */
    fun handle(error: Throwable, context: ExecutionContext): Mono<ServerResponse> {
        val original = FailureReport.originalCause(error)
        val (status, report) = when (original) {
            is ServerWebInputException -> HttpStatus.BAD_REQUEST to FailureReport.from(error, "INVALID_BODY")
            is ResponseStatusException -> original.statusCode to
                    FailureReport.from(error, "HTTP_${original.statusCode.value()}")

            else -> classify(error, original)
        }
        if (status.is5xxServerError) {
            // Полный сбой виден только оператору; клиент получает стабильные коды.
            logger.error("Ошибка обработки запроса, идентификатор корреляции={}", context.correlationId, error)
        }
        return problem(status, context, report)
    }

    /**
     * Отвечает HTTP 404, если операция завершилась успешно, но ресурс не найден. Сбой порта
     * обрабатывается отдельно через [handle].
     */
    fun notFound(context: ExecutionContext): Mono<ServerResponse> =
        problem(HttpStatus.NOT_FOUND, context, FailureReport("RESULT_ABSENT"))

    private fun classify(error: Throwable, original: Throwable): Pair<HttpStatus, FailureReport> {
        val classification = resolver.classify(error)
        val adapterCode = unavailableCode?.invoke(original)
        return when {
            adapterCode != null && (classification == null || classification.kind == ErrorKind.UNAVAILABLE) ->
                HttpStatus.SERVICE_UNAVAILABLE to ErrorClassification(adapterCode, ErrorKind.UNAVAILABLE).report(error)

            classification != null -> classification.kind.httpStatus() to classification.report(error)
            else -> HttpStatus.INTERNAL_SERVER_ERROR to FailureReport.from(error, "REQUEST_FAILED")
        }
    }

    private fun ErrorKind.httpStatus(): HttpStatus = when (this) {
        ErrorKind.BAD_INPUT -> HttpStatus.BAD_REQUEST
        ErrorKind.REJECTED -> HttpStatus.UNPROCESSABLE_ENTITY
        ErrorKind.CONFLICT -> HttpStatus.CONFLICT
        ErrorKind.UNAVAILABLE -> HttpStatus.SERVICE_UNAVAILABLE
        ErrorKind.INTERNAL -> HttpStatus.INTERNAL_SERVER_ERROR
    }

    private fun problem(
        status: HttpStatusCode,
        context: ExecutionContext,
        report: FailureReport
    ): Mono<ServerResponse> {
        val body = ProblemDetail.forStatus(status)
        body.title = when (status.value()) {
            400 -> "Некорректный запрос"
            404 -> "Ресурс не найден"
            409 -> "Конфликт данных"
            422 -> "Команда отклонена"
            503 -> "Операция временно недоступна"
            else -> if (status.is5xxServerError) "Внутренняя ошибка" else "Ошибка запроса"
        }
        body.setProperty("code", report.code)
        body.setProperty("correlationId", context.correlationId)
        if (report.frames.isNotEmpty()) body.setProperty("frames", report.frames)
        if (report.violations.isNotEmpty()) body.setProperty("violations", report.violations)
        return ServerResponse.status(status)
            .contentType(MediaType.APPLICATION_PROBLEM_JSON)
            .header(CORRELATION_HEADER, context.correlationId)
            .bodyValue(body)
    }

    private companion object {
        val logger = LoggerFactory.getLogger(RestErrorHandler::class.java)
    }
}

internal const val CORRELATION_HEADER = "X-Correlation-Id"
