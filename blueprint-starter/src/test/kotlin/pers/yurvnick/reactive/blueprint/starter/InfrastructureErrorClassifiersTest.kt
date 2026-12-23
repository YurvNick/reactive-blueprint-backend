package pers.yurvnick.reactive.blueprint.starter

import com.datastax.oss.driver.api.core.DriverTimeoutException
import io.lettuce.core.RedisCommandTimeoutException
import io.r2dbc.postgresql.api.ErrorDetails
import io.r2dbc.postgresql.api.PostgresqlException
import io.r2dbc.spi.R2dbcException
import org.apache.kafka.common.errors.SerializationException
import org.apache.kafka.common.errors.TimeoutException
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test
import org.springframework.boot.autoconfigure.AutoConfigurations
import org.springframework.boot.test.context.FilteredClassLoader
import org.springframework.boot.test.context.runner.ApplicationContextRunner
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.core.annotation.Order
import org.springframework.dao.DataAccessResourceFailureException
import org.springframework.dao.DuplicateKeyException
import org.springframework.dao.QueryTimeoutException
import org.springframework.data.cassandra.CassandraConnectionFailureException
import org.springframework.data.redis.RedisConnectionFailureException
import org.springframework.data.redis.RedisSystemException
import pers.yurvnick.reactive.blueprint.core.ErrorClassification
import pers.yurvnick.reactive.blueprint.core.ErrorClassifier
import pers.yurvnick.reactive.blueprint.core.ErrorKind
import pers.yurvnick.reactive.blueprint.core.ErrorResolver
import java.util.concurrent.CompletionException

class InfrastructureErrorClassifiersTest {
    private val context = ApplicationContextRunner()
        .withConfiguration(AutoConfigurations.of(BlueprintAutoConfiguration::class.java))

    @Test
    fun `стартер распознаёт причины четырёх зависимостей внутри обёрток Spring и Java`() {
        val cases = listOf(
            CompletionException(TimeoutException("broker timeout")) to "KAFKA",
            RedisSystemException("redis", QueryTimeoutException("wait", RedisCommandTimeoutException())) to "REDIS",
            DataAccessResourceFailureException("postgres", PostgresError("08006")) to "POSTGRES",
            DriverTimeoutException("cassandra timeout") to "CASSANDRA",
            RedisConnectionFailureException("redis offline") to "REDIS",
            CassandraConnectionFailureException(emptyMap(), "cassandra offline", IllegalStateException()) to "CASSANDRA"
        )
        context.run { app ->
            val resolver = app.getBean(ErrorResolver::class.java)
            cases.forEach { (failure, dependency) ->
                assertEquals(
                    ErrorClassification("${dependency}_TEMPORARILY_UNAVAILABLE", ErrorKind.UNAVAILABLE),
                    resolver.classify(failure)
                )
            }
        }
    }

    @Test
    fun `ошибка уникальности PostgreSQL и ошибка сериализации Kafka остаются техническими`() {
        context.run { app ->
            val resolver = app.getBean(ErrorResolver::class.java)
            assertEquals(
                ErrorClassification("POSTGRES_FAILED", ErrorKind.INTERNAL),
                resolver.classify(DuplicateKeyException("duplicate", PostgresError("23505")))
            )
            assertEquals(
                ErrorClassification("KAFKA_FAILED", ErrorKind.INTERNAL),
                resolver.classify(SerializationException("invalid serialization"))
            )
            assertNull(resolver.classify(DataAccessResourceFailureException("источник неизвестен")))
        }
    }

    @Test
    fun `сначала работают правила приложения в порядке Order затем правила драйверов`() {
        context.withUserConfiguration(CustomErrorRules::class.java).run { app ->
            val resolver = app.getBean(ErrorResolver::class.java)
            assertEquals(
                ErrorClassification("SHOP_TIMEOUT", ErrorKind.UNAVAILABLE),
                resolver.classify(TimeoutException())
            )
            assertEquals(
                ErrorClassification("KAFKA_FAILED", ErrorKind.INTERNAL),
                resolver.classify(SerializationException())
            )
        }
    }

    @Test
    fun `стартер загружается без клиентов инфраструктуры`() {
        FilteredClassLoader(
            "org.apache.kafka", "io.r2dbc.postgresql", "org.springframework.data.cassandra",
            "com.datastax.oss.driver", "org.springframework.data.redis", "io.lettuce"
        ).use { classLoader ->
            context.withClassLoader(classLoader).run { app ->
                assertEquals(emptyMap<String, ErrorClassifier>(), app.getBeansOfType(ErrorClassifier::class.java))
                assertNull(app.getBean(ErrorResolver::class.java).classify(IllegalArgumentException()))
            }
        }
    }

    @Configuration(proxyBeanMethods = false)
    class CustomErrorRules {
        @Bean
        @Order(5)
        fun shopErrors(): ErrorClassifier = ErrorClassifier {
            if (it is TimeoutException) ErrorClassification("SHOP_TIMEOUT", ErrorKind.UNAVAILABLE) else null
        }

        @Bean
        fun genericErrors(): ErrorClassifier = ErrorClassifier {
            if (it is TimeoutException) ErrorClassification("GENERIC_TIMEOUT", ErrorKind.INTERNAL) else null
        }
    }

    private class PostgresError(private val state: String) : R2dbcException("driver details", state),
        PostgresqlException {
        override fun getErrorDetails(): ErrorDetails = ErrorDetails.fromCodeAndMessage(state, "driver details")
    }
}
