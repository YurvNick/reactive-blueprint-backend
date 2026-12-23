package pers.yurvnick.reactive.blueprint.shop.port

import pers.yurvnick.reactive.blueprint.shop.domain.CheckoutState
import pers.yurvnick.reactive.blueprint.shop.domain.CheckoutStatus
import reactor.core.publisher.Mono

/** Управляет резервом товара. Оплата и резерв хранятся отдельно, поэтому у саги есть явное действие отмены. */
internal interface ProductReservations {
    /** Создаёт резерв для заказа. Повтор с теми же данными подтверждает действующий резерв. */
    fun reserve(state: CheckoutState): Mono<Void>

    /** Снимает резерв при отмене оплаты. */
    fun release(state: CheckoutState): Mono<Void>
}

/** Проводит оплату в несколько действий, чтобы при отказе сага могла отменить авторизацию. */
internal interface CheckoutWallet {
    /** Резервирует сумму к списанию. */
    fun authorize(state: CheckoutState): Mono<Void>

    /** Завершает списание ранее авторизованной суммы. */
    fun capture(state: CheckoutState): Mono<Void>

    /** Отменяет авторизацию и возвращает сумму в доступный остаток. */
    fun cancelAuthorization(state: CheckoutState): Mono<Void>
}

/** Записывает, какой запрос начал оплату, чтобы повтор не запустил ту же сагу второй раз. */
internal interface CheckoutJournal {
    /** Возвращает `true`, если удалось зарегистрировать первую попытку. */
    fun claim(state: CheckoutState): Mono<Boolean>

    /** Возвращает сохранённое состояние или пустой результат, если оплаты ещё не было. */
    fun status(orderId: String): Mono<CheckoutStatus>

    /** Сохраняет итог оплаты до ответа клиенту. */
    fun finish(orderId: String, status: CheckoutStatus): Mono<Void>
}
