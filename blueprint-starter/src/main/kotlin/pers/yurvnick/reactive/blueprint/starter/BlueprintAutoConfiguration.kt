package pers.yurvnick.reactive.blueprint.starter

import pers.yurvnick.reactive.blueprint.core.ErrorClassifier
import pers.yurvnick.reactive.blueprint.core.ErrorResolver
import pers.yurvnick.reactive.blueprint.core.FlowFailure
import pers.yurvnick.reactive.blueprint.core.JsonEndpoints
import pers.yurvnick.reactive.blueprint.core.LoggingPolicy
import pers.yurvnick.reactive.blueprint.core.RestErrorHandler
import pers.yurvnick.reactive.blueprint.core.StepExecutor
import org.springframework.beans.factory.ObjectProvider
import org.springframework.boot.autoconfigure.AutoConfiguration
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean
import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Import
import org.springframework.web.reactive.function.client.WebClientResponseException
import reactor.core.scheduler.Schedulers
import java.net.ConnectException
import java.net.SocketTimeoutException
import java.time.Duration
import java.util.concurrent.TimeoutException

/**
 * Настройки стартера для операций, у которых приложение явно разрешило повторы.
 *
 * @property retry Ограничения и интервалы между повторными попытками.
 */
@ConfigurationProperties("blueprint.starter")
data class BlueprintStarterProperties(val retry: RetrySettings = RetrySettings())

/**
 * Правила повторных попыток с растущей задержкой. При нуле повторов выполняется только первый вызов.
 *
 * @property maxRetries Число попыток после первой.
 * @property firstBackoff Пауза перед первым повтором.
 * @property jitter Доля случайного разброса задержки от 0 до 1.
 */
data class RetrySettings(
    val maxRetries: Long = 2,
    val firstBackoff: Duration = Duration.ofMillis(100),
    val jitter: Double = 0.3
) {
    init {
        require(maxRetries >= 0) { "Число повторов должно быть неотрицательным" }
        require(firstBackoff > Duration.ZERO) { "Первая задержка должна быть положительной" }
        require(jitter in 0.0..1.0) { "Jitter должен быть между 0 и 1" }
    }
}

/**
 * Распознаёт временные сбои, когда шагу разрешены повторы и он использует правила приложения.
 * Общий классификатор удобен, если несколько адаптеров одинаково трактуют сетевые ошибки.
 */
fun interface BlueprintRetryClassifier {
    /** Определяет, может ли сбой пройти при следующей попытке. Разрешение на повтор задаётся для самого вызова. */
    fun isTransient(error: Throwable): Boolean
}

/**
 * Регистрирует фабрики паттернов и общий исполнитель через автоконфигурацию Spring Boot.
 * Приложение может объявить свой бин такого же типа, например настроить уровни журнала
 * или добавить распознавание временных ошибок своего адаптера.
 */
@AutoConfiguration
@EnableConfigurationProperties(BlueprintStarterProperties::class)
@Import(
    InfrastructureErrorClassifiers.Kafka::class,
    InfrastructureErrorClassifiers.Postgres::class,
    InfrastructureErrorClassifiers.CassandraDriver::class,
    InfrastructureErrorClassifiers.CassandraSpringData::class,
    InfrastructureErrorClassifiers.Lettuce::class,
    InfrastructureErrorClassifiers.RedisSpringData::class
)
class BlueprintAutoConfiguration {
    /** Ведёт журнал шагов и добавляет к ошибкам сведения о цепочке. */
    @Bean
    @ConditionalOnMissingBean
    fun blueprintStepExecutor(policy: ObjectProvider<LoggingPolicy>): StepExecutor =
        StepExecutor(policy.getIfAvailable { LoggingPolicy() })

    /** Распознаёт временные сетевые ошибки и недоступность HTTP-сервисов. */
    @Bean
    @ConditionalOnMissingBean
    fun blueprintRetryClassifier(): BlueprintRetryClassifier = BlueprintRetryClassifier { error ->
        val cause = (error as? FlowFailure)?.cause ?: error
        when (cause) {
            is ConnectException, is SocketTimeoutException, is TimeoutException -> true
            is WebClientResponseException -> cause.statusCode.value() in setOf(502, 503, 504)
            else -> false
        }
    }

    /** Собирает сценарии, передавая им общие правила выполнения и диагностики. */
    @Bean
    @ConditionalOnMissingBean
    fun blueprintPatterns(
        executor: StepExecutor,
        properties: BlueprintStarterProperties,
        classifier: BlueprintRetryClassifier
    ): BlueprintPatterns = BlueprintPatterns(executor, properties, classifier)

    /** Собирает правила приложения с учётом `@Order`, затем добавляет правила доступных драйверов. */
    @Bean
    @ConditionalOnMissingBean
    fun blueprintErrorResolver(classifiers: ObjectProvider<ErrorClassifier>): ErrorResolver {
        val (builtIn, application) = classifiers.orderedStream().toList()
            .partition { it is InfrastructureErrorClassifier }
        return ErrorResolver(application + builtIn)
    }

    /** Формирует HTTP-ошибки по тем же правилам классификации, что доступны обработчику Kafka. */
    @Bean
    @ConditionalOnMissingBean
    fun blueprintRestErrors(errors: ErrorResolver): RestErrorHandler = RestErrorHandler(errors)

    /** Создаёт обработчики WebFlux для обычных и реактивных функций. */
    @Bean
    @ConditionalOnMissingBean
    fun blueprintJsonEndpoints(errors: RestErrorHandler): JsonEndpoints = JsonEndpoints(Schedulers.boundedElastic(), errors)
}
