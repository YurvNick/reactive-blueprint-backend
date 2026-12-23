package pers.yurvnick.reactive.blueprint.shop.application.checkout

import pers.yurvnick.reactive.blueprint.shop.domain.CheckoutStatus
import pers.yurvnick.reactive.blueprint.shop.dto.CheckoutCommand
import pers.yurvnick.reactive.blueprint.shop.dto.CheckoutContext
import pers.yurvnick.reactive.blueprint.shop.dto.CheckoutReply
import pers.yurvnick.reactive.blueprint.shop.port.CheckoutJournal
import pers.yurvnick.reactive.blueprint.starter.ReactiveChain
import reactor.core.publisher.Mono

/** Принимает команды оплаты и позволяет проверить сохранённый результат. */
internal class CheckoutService(
    private val chain: ReactiveChain<CheckoutContext, CheckoutReply>,
    private val journal: CheckoutJournal
) {
    /** Читает сохранённое состояние оплаты, например после потери HTTP-ответа. */
    fun status(orderId: String): Mono<CheckoutStatus> = journal.status(orderId)

    /** Запускает оплату при подписке и возвращает ответ после сохранения результата. */
    fun checkout(command: CheckoutCommand): Mono<CheckoutReply> = chain.execute(CheckoutContext(command))
}
