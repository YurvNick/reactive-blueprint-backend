package pers.yurvnick.reactive.blueprint.shop.adapter.redis

import com.fasterxml.jackson.databind.ObjectMapper
import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.data.redis.connection.ReactiveRedisConnectionFactory
import org.springframework.data.redis.core.ReactiveRedisTemplate
import org.springframework.data.redis.serializer.Jackson2JsonRedisSerializer
import org.springframework.data.redis.serializer.RedisSerializationContext
import org.springframework.data.redis.serializer.StringRedisSerializer
import org.springframework.stereotype.Component
import pers.yurvnick.reactive.blueprint.core.CachePort
import pers.yurvnick.reactive.blueprint.shop.domain.CatalogItem
import reactor.core.publisher.Mono
import java.time.Duration

/**
 * Настройки общего кэша каталога. Срок жизни ограничивает время, в течение которого
 * клиенты могут видеть предыдущую цену после изменения карточки в Cassandra.
 *
 * @property catalogTtl Срок жизни карточки с момента успешной записи в Redis.
 */
@ConfigurationProperties("blueprint.shop.cache")
internal data class ShopCacheProperties(val catalogTtl: Duration = Duration.ofSeconds(30)) {
    init {
        require(catalogTtl >= Duration.ofMillis(1)) { "Срок жизни карточки в Redis должен быть не меньше 1 мс" }
    }
}

/**
 * Хранит карточки каталога в Redis, чтобы экземпляры магазина могли использовать общий кэш.
 * Версия в префиксе отделяет схему ключа и значения от будущих изменений формата.
 * Ошибки клиента доходят до обработчиков REST и Kafka с исходной причиной.
 */
@Component
internal class RedisCatalogCache(
    connectionFactory: ReactiveRedisConnectionFactory,
    mapper: ObjectMapper,
    private val properties: ShopCacheProperties
) : CachePort<String, CatalogItem> {
    private val serialization = RedisSerializationContext
        .newSerializationContext<String, CatalogItem>(StringRedisSerializer.UTF_8)
        .value(Jackson2JsonRedisSerializer(mapper, CatalogItem::class.java))
        .build()
    private val values = ReactiveRedisTemplate(connectionFactory, serialization).opsForValue()

    /** Возвращает карточку или пустой результат, если ключ отсутствует либо истёк. */
    override fun find(key: String): Mono<CatalogItem> = values.get(redisKey(key))

    /** Дожидается подтверждения Redis, который устанавливает значение и TTL одной командой. */
    override fun put(key: String, value: CatalogItem): Mono<Void> =
        values.set(redisKey(key), value, properties.catalogTtl)
            .filter { it }
            .switchIfEmpty(Mono.error { IllegalStateException("Redis не подтвердил запись позиции каталога") })
            .then()

    private fun redisKey(sku: String): String = "shop:catalog:v1:$sku"
}
