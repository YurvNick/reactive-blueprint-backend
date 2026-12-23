package pers.yurvnick.reactive.blueprint.shop

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication

/** Собирает реальные адаптеры и прикладную конфигурацию магазина. */
@SpringBootApplication(proxyBeanMethods = false)
class ShopApplication

/** Запускает приложение магазина Spring Boot. */
fun main(args: Array<String>) {
    runApplication<ShopApplication>(*args)
}
