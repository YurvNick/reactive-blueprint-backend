package pers.yurvnick.reactive.blueprint.core

import reactor.core.publisher.Mono

/** Реактивный интерфейс кэша. Реализация определяет способ хранения, время жизни и правила сброса записей. */
interface CachePort<K, V : Any> {
    /** Возвращает найденное значение. Пустой [Mono] означает, что записи в кэше нет. */
    fun find(key: K): Mono<V>

    /** Завершается после записи значения. Если кэш не подтвердил запись, передаёт ошибку. */
    fun put(key: K, value: V): Mono<Void>
}

/**
 * Сначала проверяет кэш, чтобы сократить обращения к основному источнику.
 *
 * Например, при чтении карточки товара по артикулу берёт её из кэша. Если записи нет, читает
 * хранилище, кладёт найденную карточку в кэш и возвращает её. Обращается к источнику и при
 * тех сбоях кэша, которые разрешила политика восстановления. Ошибки источника передаются
 * вызывающему. Временем жизни, сбросом и параллельной загрузкой одного ключа управляет адаптер.
 */
class CacheAside<K, V : Any>(
    cache: CachePort<K, V>,
    source: (K) -> Mono<V>,
    private val recoverable: (Throwable) -> Boolean,
    private val executor: StepExecutor?,
    cacheReadRetry: RetryPolicy? = null,
    sourceReadRetry: RetryPolicy? = null,
    cacheWriteRetry: RetryPolicy? = null
) {
    /** Собирает чтение и обновление кэша. Политика восстановления получает исходную ошибку порта. */
    constructor(
        cache: CachePort<K, V>,
        source: (K) -> Mono<V>,
        recoverable: (Throwable) -> Boolean
    ) : this(cache, source, recoverable, null)

    private data class Lookup<K>(val key: K)
    private data class Entry<K, V : Any>(val key: K, val value: V)

    private val blocks = executor ?: StepExecutor(observer = {})
    private val readCache = FlowBlock.read<Lookup<K>, V>("read-cache", cacheReadRetry) { cache.find(it.key) }
    private val readSource = FlowBlock.read<Lookup<K>, V>("read-source", sourceReadRetry) { source(it.key) }
    private val updateCache = FlowBlock.effect<Entry<K, V>>("update-cache", cacheWriteRetry) {
        cache.put(it.key, it.value)
    }

    /**
     * При подписке ищет значение в кэше. При отсутствии читает источник и кэширует найденное.
     * Из источника передаёт значение, пустой результат или ошибку.
     */
    fun find(key: K): Mono<V> {
        val result = find(key, blocks)
        return if (executor == null) result.onErrorMap(StepFailure::class.java) { it.original } else result
    }

    /**
     * Встраивает чтение через кэш в цепочку. [key] извлекает ключ из её входа.
     * Если кэш и источник не нашли значение, блок завершается без результата.
     */
    fun <I : Any> asBlock(name: String, key: (I) -> K): FlowBlock<I, V> =
        FlowBlock.composed(name) { _, input -> this@CacheAside.find(key(input), this) }

    private fun find(key: K, using: StepExecutor): Mono<V> {
        val lookup = Lookup(key)
        val fillCache = using.execute("cache-aside", readSource, lookup).flatMap { value ->
            using.execute("cache-aside", updateCache, Entry(key, value))
                .onErrorResume(::mayBypassCache) { Mono.empty() }
                .thenReturn(value)
        }
        return using.execute("cache-aside", readCache, lookup)
            .onErrorResume(::mayBypassCache) { Mono.empty() }
            .switchIfEmpty(fillCache)
    }

    private fun mayBypassCache(error: Throwable): Boolean {
        val cause = if (executor == null) (error as? StepFailure)?.original else (error as? FlowFailure)?.cause
        return recoverable(cause ?: error)
    }
}

/** Встраивает чтение через кэш, если вход блока уже является ключом. */
fun <K : Any, V : Any> CacheAside<K, V>.asBlock(name: String): FlowBlock<K, V> =
    asBlock(name) { it }
