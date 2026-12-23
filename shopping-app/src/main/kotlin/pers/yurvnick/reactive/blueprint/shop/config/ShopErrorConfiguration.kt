package pers.yurvnick.reactive.blueprint.shop.config

import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import pers.yurvnick.reactive.blueprint.core.ErrorClassification
import pers.yurvnick.reactive.blueprint.core.ErrorClassifier
import pers.yurvnick.reactive.blueprint.core.ErrorKind
import pers.yurvnick.reactive.blueprint.shop.port.CatalogTemporarilyUnavailable

/** Добавляет правила приложения к общему обработчику REST и Kafka. */
@Configuration(proxyBeanMethods = false)
internal class ShopErrorConfiguration {
    /** Даёт сбою каталога один код на обеих границах, независимо от причины в драйвере. */
    @Bean
    fun catalogErrors(): ErrorClassifier = ErrorClassifier { error ->
        (error as? CatalogTemporarilyUnavailable)?.let { ErrorClassification(it.code, ErrorKind.UNAVAILABLE) }
    }
}
