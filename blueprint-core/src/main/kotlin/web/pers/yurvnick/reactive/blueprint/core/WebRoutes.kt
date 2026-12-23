package pers.yurvnick.reactive.blueprint.core

import org.springframework.http.HttpStatus
import org.springframework.web.reactive.function.server.HandlerFunction
import org.springframework.web.reactive.function.server.ServerRequest
import org.springframework.web.reactive.function.server.ServerResponse
import org.springframework.web.server.ServerWebInputException
import reactor.core.publisher.Mono
import reactor.core.scheduler.Scheduler
import java.net.URI
import java.util.UUID

/**
 * Обработчики WebFlux для типовых JSON-маршрутов. Читают тело, вызывают сервис и формируют ответ.
 *
 * Например, `endpoints.reactive(CreateOrder::class.java, HttpStatus.CREATED, orders::create)`.
 * [sync] выполняет обычный вызов на переданном планировщике, [accepted] подтверждает приём
 * долгого задания, а [respond] позволяет выбрать статус по результату операции.
 * [RestErrorHandler] отвечает за одинаковый формат ошибок на всех маршрутах.
 */
class JsonEndpoints(private val blockingIo: Scheduler, private val errors: RestErrorHandler = RestErrorHandler()) {
    /**
     * Вызывает синхронный [service] на планировщике и отвечает со статусом [status].
     * Чтение тела и обработка ошибок работают так же, как в [respond].
     */
    fun <I : Any, O : Any> sync(
        input: Class<I>,
        status: HttpStatus,
        service: (I) -> O
    ): HandlerFunction<ServerResponse> = reactive(input, status) { command ->
        Mono.fromCallable { service(command) }.subscribeOn(blockingIo)
    }

    /** Вызывает неблокирующий [service]. При успехе отвечает с заданным HTTP-статусом [status]. */
    fun <I : Any, O : Any> reactive(
        input: Class<I>,
        status: HttpStatus,
        service: (I) -> Mono<O>
    ): HandlerFunction<ServerResponse> = respond(input, service) { ServerResponse.status(status) }

    /** После подтверждения приёма возвращает HTTP 202 и заголовок `Location` с адресом [TaskAccepted.statusUrl]. */
    fun <I : Any> accepted(
        input: Class<I>,
        service: (I) -> Mono<TaskAccepted>
    ): HandlerFunction<ServerResponse> = respond(input, service) { value ->
        ServerResponse.accepted().location(URI.create(value.statusUrl))
    }

    /**
     * Читает тело как [input], вызывает [service] и строит ответ с помощью [success].
     * Пустой результат даёт 404. [RestErrorHandler] выбирает статус по исходной причине.
     * Неверный формат тела даёт 400, [StateConflict] — 409, [InvalidCommand] — 422,
     * а [OperationUnavailable] — 503. Идентификатор запроса доступен шагам в Reactor Context.
     */
    fun <I : Any, O : Any> respond(
        input: Class<I>,
        service: (I) -> Mono<O>,
        success: (O) -> ServerResponse.BodyBuilder
    ): HandlerFunction<ServerResponse> = HandlerFunction { request ->
        handle({
            request.bodyToMono(input)
                .switchIfEmpty(Mono.error { ServerWebInputException("Ожидалось тело запроса в JSON") })
                .flatMap(service)
        }, success)
    }

    /**
     * Создаёт обработчик чтения, которому нужен [ServerRequest], например для получения
     * идентификатора из пути. Пустой результат даёт 404, а ошибки обрабатывает [RestErrorHandler].
     */
    fun <O : Any> read(service: (ServerRequest) -> Mono<O>): HandlerFunction<ServerResponse> =
        HandlerFunction { request -> handle({ service(request) }) { ServerResponse.ok() } }

    private fun <O : Any> handle(
        invoke: () -> Mono<O>,
        success: (O) -> ServerResponse.BodyBuilder
    ): Mono<ServerResponse> {
        val trace = ExecutionContext(UUID.randomUUID().toString())
        val response = Mono.defer(invoke)
            .flatMap { value ->
                success(value).header(CORRELATION_HEADER, trace.correlationId).bodyValue(value)
            }
            .switchIfEmpty(Mono.defer { errors.notFound(trace) })
            .onErrorResume { errors.handle(it, trace) }
        return trace.propagate(response)
    }
}
