package pers.yurvnick.reactive.blueprint.core

import reactor.core.publisher.Mono

/**
 * Значение и версия записи. Версия позволяет проверить, что запись не изменилась после чтения.
 *
 * @property version Версия прочитанной записи.
 * @property value Значение прочитанной записи.
 */
data class Versioned<V : Any>(val version: Long, val value: V)

/** Результат сравнения данных и, если требовалось, попытки исправления. */
enum class RepairResult {
    /** Сравниваемые значения совпали. */
    MATCHED,

    /** Пробная сверка обнаружила расхождение. */
    DIFF_FOUND,

    /** Данные успешно исправлены. */
    REPAIRED,

    /** Запись изменилась во время сверки. Исправление не применялось. */
    VERSION_CHANGED
}

/**
 * Сверяет данные основного источника с копией и при необходимости исправляет расхождение.
 *
 * Например, витрина может показывать устаревший остаток товара. Пробная сверка [run]
 * сообщит о расхождении. При записи адаптер проверит версию копии, полученную во время чтения.
 * Если за это время её уже обновили, результатом будет [RepairResult.VERSION_CHANGED].
 */
class Reconciliation<K, V : Any>(
    authoritative: (K) -> Mono<V>,
    observed: (K) -> Mono<Versioned<V>>,
    repairIfVersion: (K, Long, V) -> Mono<Boolean>,
    private val executor: StepExecutor?,
    authoritativeRetry: RetryPolicy? = null,
    observedRetry: RetryPolicy? = null,
    equivalent: (V, V) -> Boolean = { left, right -> left == right }
) {
    /** Собирает сверку со своим правилом сравнения. Ошибки портов передаются вызывающему коду напрямую. */
    constructor(
        authoritative: (K) -> Mono<V>,
        observed: (K) -> Mono<Versioned<V>>,
        repairIfVersion: (K, Long, V) -> Mono<Boolean>,
        equivalent: (V, V) -> Boolean = { left, right -> left == right }
    ) : this(authoritative, observed, repairIfVersion, null, equivalent = equivalent)

    private data class Lookup<K>(val key: K)
    private data class Snapshot<K, V : Any>(
        val key: K,
        val expected: V,
        val actual: Versioned<V>,
        val dryRun: Boolean,
        val result: RepairResult? = null
    )

    private val blocks = executor ?: StepExecutor(observer = {})
    private val readAuthoritative = FlowBlock.read<Lookup<K>, V>("read-authoritative", authoritativeRetry) {
        authoritative(it.key)
    }
    private val readObserved = FlowBlock.read<Lookup<K>, Versioned<V>>("read-observed", observedRetry) {
        observed(it.key)
    }
    private val compare = FlowBlock.sync<Snapshot<K, V>, Snapshot<K, V>>("compare-snapshots") { snapshot ->
        val result = when {
            equivalent(snapshot.expected, snapshot.actual.value) -> RepairResult.MATCHED
            snapshot.dryRun -> RepairResult.DIFF_FOUND
            else -> null
        }
        snapshot.copy(result = result)
    }
    private val repair = FlowBlock.write<Snapshot<K, V>, Boolean>("repair-if-version") {
        repairIfVersion(it.key, it.actual.version, it.expected)
    }
    private val repairResult = FlowBlock.sync<Boolean, RepairResult>("repair-result") {
        if (it) RepairResult.REPAIRED else RepairResult.VERSION_CHANGED
    }

    /**
     * Читает оба значения, сравнивает их и при расхождении может исправить копию с проверкой версии.
     * В пробном режиме сообщает только о расхождении. Если обязательное чтение или запись
     * завершатся без результата, возвращает ошибку.
     */
    fun run(key: K, dryRun: Boolean): Mono<RepairResult> {
        val result = run(key, dryRun, blocks)
        return if (executor == null) result.onErrorMap(StepFailure::class.java) { it.original } else result
    }

    /**
     * Встраивает сверку в цепочку. Функции [key] и [dryRun] выбирают из входа запись
     * и режим проверки. Следующий блок получает итог сравнения или попытки исправления.
     */
    fun <I : Any> asBlock(
        name: String,
        key: (I) -> K,
        dryRun: (I) -> Boolean
    ): FlowBlock<I, RepairResult> =
        FlowBlock.composed(name) { _, input -> this@Reconciliation.run(key(input), dryRun(input), this) }

    private fun run(key: K, dryRun: Boolean, using: StepExecutor): Mono<RepairResult> {
        val lookup = Lookup(key)
        val snapshots = using.execute("reconciliation", readAuthoritative, lookup)
            .zipWith(using.execute("reconciliation", readObserved, lookup)) { expected, actual ->
                Snapshot(key, expected, actual, dryRun)
            }
            .switchIfEmpty(Mono.error { IllegalStateException("Для сверки необходимы оба снимка") })
        return using.append("reconciliation", snapshots, compare).flatMap { decision ->
            decision.result?.let { return@flatMap Mono.just(it) }
            val edited = using.execute("reconciliation", repair, decision)
                .switchIfEmpty(Mono.error { IllegalStateException("Операция исправления должна вернуть результат") })
            using.append("reconciliation", edited, repairResult)
        }
    }
}
