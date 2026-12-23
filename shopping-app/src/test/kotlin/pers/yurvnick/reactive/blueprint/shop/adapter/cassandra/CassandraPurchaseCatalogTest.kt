package pers.yurvnick.reactive.blueprint.shop.adapter.cassandra

import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Test
import org.mockito.Mockito.mock
import org.mockito.Mockito.`when`
import org.springframework.data.cassandra.CassandraDriverTimeoutException
import org.springframework.data.cassandra.core.ReactiveCassandraOperations
import org.springframework.data.cassandra.core.cql.QueryOptions
import org.springframework.data.cassandra.core.query.Criteria.where
import org.springframework.data.cassandra.core.query.Query.query
import pers.yurvnick.reactive.blueprint.shop.adapter.cassandra.entity.CatalogItemEntity
import pers.yurvnick.reactive.blueprint.shop.domain.CatalogItem
import pers.yurvnick.reactive.blueprint.shop.port.CatalogTemporarilyUnavailable
import reactor.core.publisher.Mono
import reactor.test.StepVerifier
import java.time.Duration

class CassandraPurchaseCatalogTest {
    private val cassandra = mock(ReactiveCassandraOperations::class.java)
    private val catalog = CassandraPurchaseCatalog(cassandra)
    private val query = query(where("sku").`is`("book"))
        .queryOptions(QueryOptions.builder().idempotent(true).build())
    private val verifyTimeout = Duration.ofSeconds(2)

    @Test
    fun `адаптер ищет товар по артикулу и возвращает данные каталога`() {
        `when`(cassandra.selectOne(query, CatalogItemEntity::class.java))
            .thenReturn(Mono.just(CatalogItemEntity("book", 1500, true)))

        StepVerifier.create(catalog.item("book"))
            .expectNext(CatalogItem("book", 1500, true)).expectComplete().verify(verifyTimeout)
    }

    @Test
    fun `если товара нет, адаптер возвращает пустой ответ`() {
        `when`(cassandra.selectOne(query, CatalogItemEntity::class.java)).thenReturn(Mono.empty())

        StepVerifier.create(catalog.item("book")).expectComplete().verify(verifyTimeout)
    }

    @Test
    fun `таймаут Spring Data становится причиной временного сбоя каталога`() {
        val timeout = CassandraDriverTimeoutException("Cassandra не ответила", IllegalStateException())
        `when`(cassandra.selectOne(query, CatalogItemEntity::class.java)).thenReturn(Mono.error(timeout))

        StepVerifier.create(catalog.item("book")).expectErrorSatisfies {
            check(it is CatalogTemporarilyUnavailable)
            assertSame(timeout, it.cause)
        }.verify(verifyTimeout)
    }
}
