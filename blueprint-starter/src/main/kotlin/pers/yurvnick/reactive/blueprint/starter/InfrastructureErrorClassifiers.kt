package pers.yurvnick.reactive.blueprint.starter

import pers.yurvnick.reactive.blueprint.core.ErrorClassification
import pers.yurvnick.reactive.blueprint.core.ErrorClassifier
import pers.yurvnick.reactive.blueprint.core.ErrorKind
import com.datastax.oss.driver.api.core.AllNodesFailedException
import com.datastax.oss.driver.api.core.DriverException
import com.datastax.oss.driver.api.core.DriverTimeoutException
import com.datastax.oss.driver.api.core.servererrors.OverloadedException
import com.datastax.oss.driver.api.core.servererrors.ReadTimeoutException
import com.datastax.oss.driver.api.core.servererrors.UnavailableException
import com.datastax.oss.driver.api.core.servererrors.WriteTimeoutException
import io.lettuce.core.RedisCommandTimeoutException
import io.lettuce.core.RedisConnectionException
import io.lettuce.core.RedisException
import io.r2dbc.postgresql.api.PostgresqlException
import io.r2dbc.spi.R2dbcNonTransientResourceException
import io.r2dbc.spi.R2dbcTransientException
import org.apache.kafka.common.KafkaException
import org.apache.kafka.common.errors.RetriableException
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.core.Ordered
import org.springframework.core.annotation.Order
import org.springframework.data.cassandra.CassandraConnectionFailureException
import org.springframework.data.cassandra.CassandraDriverTimeoutException
import org.springframework.data.cassandra.CassandraInsufficientReplicasAvailableException
import org.springframework.data.cassandra.CassandraReadTimeoutException
import org.springframework.data.cassandra.CassandraWriteTimeoutException
import org.springframework.data.redis.RedisConnectionFailureException
import org.springframework.data.redis.RedisSystemException
import java.util.Collections
import java.util.IdentityHashMap

/** Помечает правила стартера, чтобы их можно было применить после правил приложения. */
internal class InfrastructureErrorClassifier(private val rule: ErrorClassifier) : ErrorClassifier by rule

/** Загружает правила по отдельности, когда соответствующий клиент доступен в приложении. */
internal object InfrastructureErrorClassifiers {
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = ["org.apache.kafka.common.KafkaException"])
    class Kafka {
        @Bean
        fun blueprintKafkaErrors(): ErrorClassifier = InfrastructureErrorClassifier { error ->
            error.causes().filterIsInstance<KafkaException>().firstOrNull()?.let { kafka ->
                dependencyError("KAFKA", kafka is RetriableException)
            }
        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = ["io.r2dbc.postgresql.api.PostgresqlException"])
    class Postgres {
        @Bean
        fun blueprintPostgresErrors(): ErrorClassifier = InfrastructureErrorClassifier { error ->
            error.causes().filterIsInstance<PostgresqlException>().firstOrNull()?.let { postgres ->
                val state = postgres.errorDetails.code
                val unavailable = postgres is R2dbcTransientException ||
                    (state == null && postgres is R2dbcNonTransientResourceException) ||
                    state in temporaryPostgresStates
                dependencyError("POSTGRES", unavailable)
            }
        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = ["com.datastax.oss.driver.api.core.DriverException"])
    class CassandraDriver {
        @Bean
        fun blueprintCassandraDriverErrors(): ErrorClassifier = InfrastructureErrorClassifier { error ->
            error.causes().filterIsInstance<DriverException>().firstOrNull()?.let { cassandra ->
                dependencyError("CASSANDRA", when (cassandra) {
                    is DriverTimeoutException, is AllNodesFailedException, is UnavailableException,
                    is ReadTimeoutException, is WriteTimeoutException, is OverloadedException -> true
                    else -> false
                })
            }
        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = ["org.springframework.data.cassandra.CassandraConnectionFailureException"])
    class CassandraSpringData {
        @Bean
        @Order(Ordered.LOWEST_PRECEDENCE - 1)
        fun blueprintCassandraSpringDataErrors(): ErrorClassifier = InfrastructureErrorClassifier { error ->
            error.causes().firstNotNullOfOrNull { cause ->
                when (cause) {
                    is CassandraConnectionFailureException, is CassandraDriverTimeoutException,
                    is CassandraInsufficientReplicasAvailableException, is CassandraReadTimeoutException,
                    is CassandraWriteTimeoutException -> dependencyError("CASSANDRA", unavailable = true)
                    else -> null
                }
            }
        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = ["io.lettuce.core.RedisException"])
    class Lettuce {
        @Bean
        @Order(Ordered.LOWEST_PRECEDENCE - 1)
        fun blueprintLettuceErrors(): ErrorClassifier = InfrastructureErrorClassifier { error ->
            error.causes().filterIsInstance<RedisException>().firstOrNull()?.let { redis ->
                dependencyError("REDIS", redis is RedisConnectionException || redis is RedisCommandTimeoutException)
            }
        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = ["org.springframework.data.redis.RedisConnectionFailureException"])
    class RedisSpringData {
        @Bean
        fun blueprintRedisSpringDataErrors(): ErrorClassifier = InfrastructureErrorClassifier { error ->
            error.causes().firstNotNullOfOrNull { cause ->
                when (cause) {
                    is RedisConnectionFailureException -> dependencyError("REDIS", unavailable = true)
                    is RedisSystemException -> dependencyError("REDIS", unavailable = false)
                    else -> null
                }
            }
        }
    }

    private val temporaryPostgresStates =
        setOf("08000", "08001", "08003", "08006", "40001", "40P01", "53300", "57P01", "57P02", "57P03")
}

private fun dependencyError(dependency: String, unavailable: Boolean): ErrorClassification =
    if (unavailable) ErrorClassification("${dependency}_TEMPORARILY_UNAVAILABLE", ErrorKind.UNAVAILABLE)
    else ErrorClassification("${dependency}_FAILED", ErrorKind.INTERNAL)

private fun Throwable.causes(): Sequence<Throwable> {
    val visited = Collections.newSetFromMap(IdentityHashMap<Throwable, Boolean>())
    return generateSequence(this) { it.cause }.takeWhile(visited::add)
}
