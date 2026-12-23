package pers.yurvnick.reactive.blueprint.shop.config

import pers.yurvnick.reactive.blueprint.core.LogLevel
import pers.yurvnick.reactive.blueprint.core.LoggingPolicy
import pers.yurvnick.reactive.blueprint.core.StepEvent
import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration

/** Уровни журнала для шагов HTTP, Kafka и фоновой обработки. */
@ConfigurationProperties("blueprint.logging")
internal data class ShopLoggingProperties(
    val flows: Map<String, Map<StepEvent, LogLevel>> = emptyMap(),
    val steps: Map<String, Map<String, Map<StepEvent, LogLevel>>> = emptyMap()
)

/** Подключает настройки магазина к общему журналу библиотеки. */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(ShopLoggingProperties::class)
internal class ShopLoggingConfiguration {
    /** Настраивает уровни для отдельных цепочек и шагов. Остальные события используют значения по умолчанию. */
    @Bean
    fun shopLoggingPolicy(settings: ShopLoggingProperties): LoggingPolicy =
        LoggingPolicy(
            flows = settings.flows,
            steps = settings.steps.flatMap { (flow, values) ->
                values.map { (step, events) -> (flow to step) to events }
            }.toMap()
        )
}
