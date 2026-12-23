package pers.yurvnick.reactive.blueprint.shop.validation

import org.springframework.stereotype.Component
import pers.yurvnick.reactive.blueprint.core.Validation
import pers.yurvnick.reactive.blueprint.core.Validator
import pers.yurvnick.reactive.blueprint.core.Violation
import pers.yurvnick.reactive.blueprint.shop.domain.CatalogItem
import pers.yurvnick.reactive.blueprint.shop.dto.PurchaseCommand

/** Проверяет идентификатор покупки. Он входит в адрес заказа и помогает распознать повтор команды. */
@Component
internal class OrderIdValidator : Validator<PurchaseCommand> {
    /** Проверяет только допустимые символы и длину идентификатора. */
    override fun validate(input: PurchaseCommand): Violation? =
        if (orderId.matches(input.orderId)) null
        else Violation(
            field = "orderId",
            code = "PURCHASE_ID_INVALID",
            message = "Укажите от 1 до 128 латинских букв, цифр, точек, подчёркиваний или дефисов."
        )

    private companion object {
        val orderId = Regex("[a-zA-Z0-9._-]{1,128}")
    }
}

/** Проверяет допустимое количество товара до загрузки каталога. */
@Component
internal class QuantityValidator : Validator<PurchaseCommand> {
    /** Возвращает нарушение, если количество меньше 1 или больше 100. */
    override fun validate(input: PurchaseCommand): Violation? =
        if (input.quantity in 1..100) null
        else Violation("quantity", "PURCHASE_QUANTITY_INVALID", "Количество должно быть от 1 до 100.")
}

/** Проверяет формат артикула до обращения к каталогу. */
@Component
internal class SkuValidator : Validator<PurchaseCommand> {
    /** Проверяет длину артикула и набор допустимых символов. */
    override fun validate(input: PurchaseCommand): Violation? =
        if (sku.matches(input.sku)) null
        else Violation("sku", "PURCHASE_SKU_INVALID", "Артикул должен содержать от 1 до 128 допустимых символов.")

    private companion object {
        val sku = Regex("[a-zA-Z0-9._-]{1,128}")
    }
}

/** Запрошенный артикул и найденный товар для проверки результата чтения. */
internal data class CatalogValidation(val sku: String, val item: CatalogItem?)

/** Проверяет, что каталог вернул товар с запрошенным артикулом. */
@Component
internal class CatalogItemValidator : Validator<CatalogValidation> {
    /** Возвращает нарушение, если товар отсутствует или его артикул отличается. */
    override fun validate(input: CatalogValidation): Violation? =
        if (input.item?.sku == input.sku) null
        else Violation("sku", "PRODUCT_UNKNOWN", "Позиция с таким артикулом не найдена в каталоге.")
}

/**
 * Разводит проверки покупки по этапам. Сначала проверяет поля команды, а после чтения
 * каталога убеждается, что найден нужный товар.
 */
@Component
internal class ShopValidation(
    orderId: OrderIdValidator,
    quantity: QuantityValidator,
    sku: SkuValidator,
    catalogItem: CatalogItemValidator
) {
    private val commandValidation = Validation(listOf(orderId, quantity, sku))
    private val catalogValidation = Validation(listOf(catalogItem))

    /** Собирает ошибки команды и останавливает обработку до обращения к каталогу. */
    fun validateCommand(command: PurchaseCommand) = commandValidation.requireValid(command)

    /** Возвращает найденный товар после проверки, чтобы следующий шаг мог рассчитать стоимость. */
    fun validateCatalog(sku: String, item: CatalogItem?): CatalogItem {
        catalogValidation.requireValid(CatalogValidation(sku, item))
        return checkNotNull(item)
    }
}
