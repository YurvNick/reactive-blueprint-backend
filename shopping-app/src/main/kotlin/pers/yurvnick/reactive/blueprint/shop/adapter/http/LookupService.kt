package pers.yurvnick.reactive.blueprint.shop.adapter.http

import pers.yurvnick.reactive.blueprint.starter.BlueprintPatterns
import pers.yurvnick.reactive.blueprint.starter.ReactiveChain
import pers.yurvnick.reactive.blueprint.starter.Step
import reactor.core.publisher.Mono

/** Состояние запроса на чтение записи по ключу. */
internal data class LookupContext<T : Any>(val id: String, val item: T? = null)

/** Собирает сервис чтения. Отсутствие записи передаётся HTTP-обработчику пустым сигналом. */
internal fun <T : Any, R : Any> BlueprintPatterns.lookupService(
    name: String,
    read: (String) -> Mono<T>,
    reply: (String, T) -> R
): ReactiveChain<LookupContext<T>, R> = service(
    name = name,
    blocks = listOf(
        Step.readOptional("read-record", call = { read(it.id) }) { context, item -> context.copy(item = item) }
    ),
    result = Step.reply("read-reply") { context -> context.item?.let { reply(context.id, it) } }
)
