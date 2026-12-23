# Reactive Blueprint

Как одна покупка проходит путь от бизнес-идеи до ответа HTTP и подтверждения Kafka

> Магазин должен проверить команду, посчитать цену и принять решение о записи. Когда один сценарий вызывают HTTP и
> Kafka, где задать общие правила выполнения, ошибок и повторов?

---

## 1. Как идея становится стартером

- Магазин задаёт, что проверить, где взять цену и когда сохранять покупку.
- `FlowBlock<I, O>` связывает типизированный вход, операцию и результат. `StepExecutor` выполняет блок и обрабатывает
  сигналы.
- `BlueprintPatterns.service` собирает блоки приложения и финальный ответ. Паттерны внутри библиотеки строятся из тех же
  исполняемых блоков.

```mermaid
flowchart LR
    IO["Функции Kotlin и реактивные порты"] --> S["Step.validate · read · write<br/>calculate · enrich · decide"]
    DTO["DTO состояния"] --> S
    S --> B["Типизированный FlowBlock"]
    IO --> B
    B --> P["Паттерны<br/>delivery · outbox · saga · cache-aside"]
    B --> C["Сервис<br/>список блоков + финальный ответ"]
    P -->|"Вызов из блока сервиса"| C
    C --> R["StepExecutor<br/>подписка, сигналы, журнал, кадры"]
    P --> R
```

<details>
<summary>Разбор и заметки докладчика</summary>

### Что должно происходить с покупкой

По артикулу читаем товар и считаем итог. Обычную покупку подтверждаем, товар с ограничением отправляем на ручную
проверку. HTTP и Kafka должны применять одно и то же правило. Если процесс остановится после фиксации покупки, но до
подтверждения сообщения, повторная команда должна распознать уже выполненную операцию. Результат покупки тоже должен
дойти до получателей. Эти требования задают разные уровни ответственности, и их можно разнести по модулям.

### Какие задачи поставили и как проверяем решение

| Поставленная задача                                                        | Как решаем                                                                                                                                                                    | Что показать на проверке                                                                                                                                                                                                                                                                                                                                                                                                               |
|----------------------------------------------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Применить одинаковые правила покупки из HTTP, Kafka и фонового задания     | Один `purchaseService` с DTO, условием записи и отдельным блоком ответа. Порты вызываются из блоков, расчёт и проверки — обычный Kotlin                                       | Сценарий ручной проверки доходит до ответа без записи. [Тест покупки](../shopping-app/src/test/kotlin/pers/yurvnick/reactive/blueprint/shop/application/PurchaseChainComponentTest.kt)                                                                                                                                                                                                                                                 |
| Не потерять входящую команду при сбое между обработкой и подтверждением    | Inbox распознаёт повтор, постоянный отказ идёт в DLQ. Kafka фиксирует смещение после записи или подтверждения DLQ                                                             | Во время задержки подтверждения смещение исходной записи ещё не зафиксировано. [Тесты реальной Kafka](../shopping-app/src/integrationTest/kotlin/pers/yurvnick/reactive/blueprint/shop/integration/PurchaseIntegrationTest.kt)                                                                                                                                                                                                         |
| Отправить событие о сохранённой покупке даже после перезапуска отправителя | Покупка и событие пишутся одной транзакцией. Relay публикует событие и после ответа брокера обновляет отметку                                                                 | Конфликт outbox откатывает покупку и inbox. При сбое отметки следующая публикация использует тот же ID. [Сквозной откат](../shopping-app/src/integrationTest/kotlin/pers/yurvnick/reactive/blueprint/shop/integration/PurchaseIntegrationTest.kt) · [Контракт relay](../blueprint-core/src/test/kotlin/delivery/pers/yurvnick/reactive/blueprint/core/DeliveryContractsTest.kt)                                                        |
| Согласовать резерв и оплату в разных хранилищах                            | Сервис оплаты включает `saga.asBlock`. При явном отказе действуют компенсации в обратном порядке, при неизвестном исходе итог требует сверки                                  | При отказе списания снимается авторизация, затем резерв. Журнал получает итог до ответа. [Тест сервиса оплаты](../shopping-app/src/test/kotlin/pers/yurvnick/reactive/blueprint/shop/application/checkout/CheckoutComponentTest.kt)                                                                                                                                                                                                    |
| Обработать несколько покупок и вернуть отчёт по каждой                     | HTTP-импорт включает `batch.asBlock`, который запускает сервис покупки как блок на каждую строку с ограниченным параллелизмом                                                 | Пакет с успешной покупкой, ошибкой и ручной проверкой возвращает частичный результат. [Сквозной тест batch](../shopping-app/src/integrationTest/kotlin/pers/yurvnick/reactive/blueprint/shop/integration/PurchaseIntegrationTest.kt)                                                                                                                                                                                                   |
| Переиспользовать недавние чтения каталога и явно обработать сбой Redis     | Покупка включает `cache.asBlock`. При промахе блок читает Cassandra и заполняет Redis с TTL. Ошибка Redis доходит до границы транспорта                                       | Цена берётся из кэша до истечения ключа. При сбое REST даёт `503`, Kafka повторяет запись без ack. [Интеграционные тесты Redis](../shopping-app/src/integrationTest/kotlin/pers/yurvnick/reactive/blueprint/shop/integration/PurchaseIntegrationTest.kt)                                                                                                                                                                               |
| Принять долгую операцию и дать клиенту способ дождаться результата         | Маршрут регистрации использует `AsyncTasks.asBlock`. Для чтения статуса и опроса используется `statusBlock`. По истечении срока ожидания маршрут читает свежий статус ещё раз | Интеграционный тест получает `202` и читает итог задания. Компонентный тест проверяет отмену чтения по таймауту и последнее чтение. [Интеграционный тест магазина](../shopping-app/src/integrationTest/kotlin/pers/yurvnick/reactive/blueprint/shop/integration/PurchaseIntegrationTest.kt) · [Таймаут опроса](../shopping-app/src/test/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/http/PurchaseTaskStatusServiceTest.kt)    |
| Исправить устаревшую проекцию, сохранив более новые изменения              | Маршрут передаёт идентификатор заказа и флаг `dryRun` в `Reconciliation.asBlock`. При исправлении блок передаёт адаптеру прочитанную версию                                   | Пробный запуск сообщает о расхождении и оставляет снимок проекции прежним. Отдельная проверка воспроизводит смену версии между чтением и записью. [Интеграционный тест магазина](../shopping-app/src/integrationTest/kotlin/pers/yurvnick/reactive/blueprint/shop/integration/PurchaseIntegrationTest.kt) · [Контракт сверки](../blueprint-core/src/test/kotlin/process/pers/yurvnick/reactive/blueprint/core/ProcessContractsTest.kt) |
| Трактовать один сбой одинаково на разных входах                            | `ErrorClassifier` задаёт код и категорию. REST выбирает статус, Kafka решает, публиковать ли отказ в DLQ или оставить запись для повтора                                      | Клиентский код стабилен, а отчёт сохраняет кадры и нарушения. [REST-ошибки](../shopping-app/src/test/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/http/RestErrorsTest.kt) · [Kafka-ошибки](../shopping-app/src/test/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/kafka/KafkaErrorHandlerTest.kt)                                                                                                                       |

### Что именно подключает приложение

Покажите зависимость `shopping-app` в Gradle. Для этого приложения она выглядит
так. [Конфигурация Gradle](../shopping-app/build.gradle).

```groovy
implementation project(':blueprint-starter')
```

1. Spring Boot читает `AutoConfiguration.imports` из стартера и загружает
   `pers.yurvnick.reactive.blueprint.starter.BlueprintAutoConfiguration`. Это точка входа для инфраструктурных
   бинов. [Файл регистрации](../blueprint-starter/src/main/resources/META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports).
2. `BlueprintAutoConfiguration` создаёт `StepExecutor`, `BlueprintPatterns`, правила повторов и общий `ErrorResolver`.
   Исполнитель ведёт журнал и связывает ошибки с шагами. Фабрики собирают цепочки и типовые операции из функций
   магазина. Для HTTP автоконфигурация предоставляет `JsonEndpoints` и
   `RestErrorHandler`. [Бины стартера](../blueprint-starter/src/main/kotlin/pers/yurvnick/reactive/blueprint/starter/BlueprintAutoConfiguration.kt) · [Фабрики](../blueprint-starter/src/main/kotlin/pers/yurvnick/reactive/blueprint/starter/BlueprintPatterns.kt).
3. `@ConditionalOnMissingBean` позволяет приложению выбрать свои реализации. Например, магазин передаёт `LoggingPolicy`с
   настройками для конкретных шагов. Общие правила повтора задаёт `blueprint.starter.retry`, а право повторить отдельную
   операцию указывает сам
   шаг. [Журнал магазина](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/config/ShopLoggingConfiguration.kt) · [Исполнитель core](../blueprint-core/src/main/kotlin/execution/pers/yurvnick/reactive/blueprint/core/StepExecutor.kt).

```kotlin
@Bean
@ConditionalOnMissingBean
fun blueprintStepExecutor(policy: ObjectProvider<LoggingPolicy>): StepExecutor =
    StepExecutor(policy.getIfAvailable { LoggingPolicy() })

@Bean
@ConditionalOnMissingBean
fun blueprintPatterns(
    executor: StepExecutor,
    properties: BlueprintStarterProperties,
    classifier: BlueprintRetryClassifier
): BlueprintPatterns = BlueprintPatterns(executor, properties, classifier)
```

В `BlueprintPatterns.service` конфигурация передаёт блоки состояния и отдельный блок результата. Фабрика принимает
готовые `FlowBlock` или описание через `Step`, которое собирается в те же блоки. Готовый сервис или паттерн можно
подключить через `asBlock(имя)`. Для выбора входа используйте `mapInput`, для переноса результата в DTO — `inState`.
Вложенные блоки запускаются через исполнитель и Reactor Context родителя. Обычная функция выполняется внутри оператора
Reactor, а потоковые блоки передают элементы дальше по спросу
подписчика. [Фабрика](../blueprint-starter/src/main/kotlin/pers/yurvnick/reactive/blueprint/starter/BlueprintPatterns.kt) · [Модель блока](../blueprint-core/src/main/kotlin/execution/pers/yurvnick/reactive/blueprint/core/FlowBlock.kt) · [Исполнитель](../blueprint-core/src/main/kotlin/execution/pers/yurvnick/reactive/blueprint/core/StepExecutor.kt).

### Кто принимает решения

| Слой                | За что отвечает                                                                                      |
|---------------------|------------------------------------------------------------------------------------------------------|
| `blueprint-core`    | Блоки, исполнитель, сигналы Reactor, журнал, повторы и порядок операций внутри паттернов             |
| `blueprint-starter` | Spring-бины, сборка `service` и фабрики `delivery`, `outboxResult`, `saga` и других паттернов        |
| `shopping-app`      | Цена и проверка товара, ветви обработки, схема PostgreSQL, события, связи с Kafka, Cassandra и Redis |

**Показать.** Начните с `BlueprintStarterComponentTest`, где Spring принимает пользовательский исполнитель. Затем
откройте `ShopConfiguration.purchaseService`. Здесь `BlueprintPatterns` становится реальной сборкой покупки. Сами
проверки и правила можно открыть из ссылок на методы в списке
шагов. [Тест автоконфигурации](../blueprint-starter/src/test/kotlin/pers/yurvnick/reactive/blueprint/starter/BlueprintStarterComponentTest.kt) · [Сборка покупки](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/config/ShopConfiguration.kt).

</details>

---

## 2. Как стартер становится сценарием покупки

`ShopConfiguration.purchaseService` получает `BlueprintPatterns`, каталог, хранилище и валидаторы. В списке шагов видны
бизнес-операции и условие записи.

```kotlin
Step.validate("validate-command", steps::validateCommand),
Step.useOptional("load-catalog", block = catalog, input = { it.command.sku }) { context, item ->
    context.copy(catalogItem = item)
},
Step.validate("validate-reference", steps::validateReference),
Step.decide("decide", steps::decide),
Step.branch("store-if-confirmed", whenState = steps::shouldStore, chain = storePurchase)
```

При `Confirm` запускается дочерняя цепочка `store-purchase`. При `Review` сразу формируется `purchase-reply` с
результатом ручной проверки.

```mermaid
flowchart LR
    H["POST /shop/orders"] --> C["Цепочка покупки<br/>проверка → чтение → решение"]
    K["Команда Kafka"] --> I["delivery / inbox"]
    I --> C
    A["POST /shop/orders/async"] --> Q["asyncTasks"]
    Q --> W["Обработчик задания"]
    W --> C
    C -->|"Нужна проверка"| R["Финальный шаг<br/>purchase-reply"]
    C -->|"Можно сохранить"| B["Дочерняя ветка<br/>outbox.asBlock"]
    B --> R
    B --> O["Таблица outbox<br/>в транзакции с покупкой"]
    O --> P["relay → Kafka"]
    P --> I2["delivery для результата"]
    I2 --> J["Проекция результата в PostgreSQL"]
    S["POST /shop/checkout"] --> G["Валидация → загрузка заказа → saga → ответ"]
```

<details>
<summary>Разбор и заметки докладчика</summary>

### От входа к правилу

1. `ShopRoutes` принимает `PurchaseCommand` и вызывает `PurchaseService.place`. Новая команда Kafka попадает в тот же
   метод после проверки inbox. `place` создаёт начальный `PurchaseContext`. В нём есть команда и, для Kafka, ключ inbox.
   Товар, решение и результат записи появятся на следующих
   шагах. [HTTP-маршрут](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/http/ShopRoutes.kt) · [Сервис](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/application/PurchaseService.kt) · [Контекст покупки](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/dto/PurchaseContext.kt).
2. После подписки `ReactiveChain` запускает `validate-command`. `ShopValidation` собирает независимые нарушения полей до
   обращения к каталогу. `load-catalog` передаёт артикул готовому блоку cache-aside. Блок читает карточку из Redis и при
   промахе обращается к Cassandra. `Step.useOptional` передаёт результат в функцию обогащения. Если товара нет, контекст
   получает `null`, а следующая проверка выдаёт
   `PRODUCT_UNKNOWN`. [Сборка покупки](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/config/ShopConfiguration.kt) · [Адаптер Redis](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/redis/RedisCatalogCache.kt) · [Адаптер каталога](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/cassandra/CassandraPurchaseCatalog.kt).
3. `decide` передаёт `PurchaseRules` номер заказа, количество и проверенный товар. Правило умножает цену на количество и
   возвращает `Confirm` или `Review`. `PurchaseSteps` сохраняет решение в
   контексте. [Предметное правило](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/domain/Purchase.kt).

### От решения к записи и ответу

При `Confirm` дочерняя цепочка получает текущий контекст. `PurchaseSteps.confirmed` обычной Kotlin-функцией извлекает
покупку и ключ inbox. `outbox.asBlock` записывает покупку, ключ и событие, а `inState` переносит `PurchaseWrite` обратно
в DTO. Внутри outbox блок построения события передаёт данные блоку атомарной записи
PostgreSQL. [Конфигурация покупки](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/config/ShopConfiguration.kt) · [Запись в PostgreSQL](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/postgres/R2dbcPurchaseStore.kt).

```kotlin
val storePurchase = patterns.service<PurchaseContext, PurchaseContext>(
    "store-purchase",
    Step.reply("stored-purchase-context") { it },
    outbox.asBlock("atomic-outbox").inState("write-outbox", steps::confirmed) { context, write ->
        context.copy(write = write)
    }
)
```

`PurchaseSteps.reply` собирает `PurchaseReply`. Для подтверждённой записи ответ содержит сумму и признак `applied`. Для
`Review` он сообщает о необходимости ручной проверки. HTTP-адаптер превращает новую подтверждённую покупку в `201` с
`Location`, а повтор или ручную проверку в `200`. При отказе цепочки ответ строит обработчик
ошибок. [Сборка ответа](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/application/PurchaseSteps.kt) · [HTTP-статусы](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/http/ShopRoutes.kt).

### Из каких операций собирать цепочки

| Задача                     | Операция                                                                                                                                                                                                                                      |
|----------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Проверить поля или ссылку  | `Step.validate` вызывает Kotlin-метод. Исключение останавливает цепочку                                                                                                                                                                       |
| Загрузить данные           | `Step.read` требует значение. `Step.readOptional` передаёт отсутствие записи в функцию обогащения                                                                                                                                             |
| Записать данные            | `Step.write` ждёт результат записи. `Step.writeOptional` допускает отсутствие результата, например если очередь пуста. `Step.writeEffect` ждёт завершение `Mono<Void>`                                                                        |
| Дополнить контекст         | `Step.enrich` преобразует DTO обычной функцией. `Step.calculate` вычисляет отдельное значение и присоединяет его к DTO                                                                                                                        |
| Принять решение            | `Step.decide` сохраняет решение в контексте, чтобы следующий шаг мог проверить его                                                                                                                                                            |
| Подключить ветку           | `Step.branch` запускает дочернюю цепочку при выполнении условия. При пропуске родитель продолжает работу с тем же состоянием                                                                                                                  |
| Вложить паттерн или сервис | `asBlock` даёт исполняемый блок. В списке `Step` его подключают через `Step.use` для обязательного результата или `Step.useOptional` для возможного пустого завершения. В списке `FlowBlock` вход и результат связывает с DTO метод `inState` |
| Сформировать ответ         | `Step.reply` превращает итоговый DTO в ответ обычной Kotlin-функцией                                                                                                                                                                          |

Предметные данные передаются в DTO. Идентификатор корреляции доступен через Reactor Context. `execute` возвращает`Mono`,
а `executeStream` и `executeAll` работают с `Flux`. Потоковый шаг учитывает спрос подписчика. Отмена доходит до текущего
вызова. Финальный метод вызывается для успешно полученного состояния. Если финальная функция возвращает `null`,
обработчик чтения отвечает
`404`. [Исполнитель цепочки](../blueprint-starter/src/main/kotlin/pers/yurvnick/reactive/blueprint/starter/ReactiveChain.kt) · [Фабрики шагов](../blueprint-starter/src/main/kotlin/pers/yurvnick/reactive/blueprint/starter/Step.kt) · [Тесты сигналов](../blueprint-starter/src/test/kotlin/pers/yurvnick/reactive/blueprint/starter/ReactiveChainTest.kt).

### Что видит клиент и что остаётся в журнале

При исключении `StepExecutor` добавляет к исходной причине имя шага. Граница сценария дополняет его именем цепочки. В
отчёте `FailureReport` остаются стабильный код, диагностические кадры и нарушения полей. Например, при `quantity: 0`
можно проследить первичный `PURCHASE_QUANTITY_INVALID`, шаг `validate-command` и цепочку `purchase`. HTTP получает
`application/problem+json` и `X-Correlation-Id`. Исходное исключение технического сбоя доступно оператору в
журнале. [Разметка ошибок](../blueprint-core/src/main/kotlin/execution/pers/yurvnick/reactive/blueprint/core/Diagnostics.kt) · [HTTP-обработчик](../blueprint-core/src/main/kotlin/web/pers/yurvnick/reactive/blueprint/core/RestErrorHandler.kt) · [Тест HTTP-границы](../shopping-app/src/test/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/http/RestErrorsTest.kt).

### Как подключить собственное правило ошибок

`RestErrorHandler` и `KafkaErrorHandler` получают один `ErrorResolver` из Spring. Он снимает обёртку `FlowFailure`,
распознаёт явные предметные отказы из ядра, а затем проверяет бины `ErrorClassifier`. У каждой ошибки есть код и
категория. Первый подходящий классификатор определяет их, а отчёт сохраняет `frames` и `violations` исходной цепочки.
Правила приложения идут перед встроенными. Если своих правил несколько, приоритет можно настроить через
`@Order`. [Контракт](../blueprint-core/src/main/kotlin/execution/pers/yurvnick/reactive/blueprint/core/ErrorClassification.kt) · [Автоконфигурация](../blueprint-starter/src/main/kotlin/pers/yurvnick/reactive/blueprint/starter/BlueprintAutoConfiguration.kt) · [KafkaErrorHandler](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/kafka/KafkaErrorHandler.kt).

| Категория     | REST  | Kafka                                             |
|---------------|-------|---------------------------------------------------|
| `BAD_INPUT`   | `400` | Отчёт в DLQ, затем подтверждение                  |
| `REJECTED`    | `422` | Отчёт в DLQ, затем подтверждение                  |
| `CONFLICT`    | `409` | Отчёт в DLQ, затем подтверждение                  |
| `UNAVAILABLE` | `503` | Код в журнале повтора, смещение не подтверждается |
| `INTERNAL`    | `500` | Код в журнале повтора, смещение не подтверждается |

Ошибки формата HTTP и переданный через WebFlux статус обрабатываются на самой HTTP-границе. Если классификация не нашла
совпадения, HTTP возвращает `500`, а Kafka сохраняет возможность повторить текущую запись. Категория ошибки сама по себе
не даёт разрешения повторить запись внутри шага. Для этого шагу нужна отдельная политика `StepRetry` и подходящая
гарантия порта.

Стартер подключает правила Kafka, Redis, PostgreSQL и Cassandra по наличию их клиентских классов. Например, таймаут
Lettuce получает `REDIS_TEMPORARILY_UNAVAILABLE`, потеря соединения PostgreSQL — `POSTGRES_TEMPORARILY_UNAVAILABLE`.
Нарушение уникальности PostgreSQL получает технический код `POSTGRES_FAILED`. Приложение может объявить конкретный
случай конфликтом команды, если знает предметную причину. Правило для Redis включается в магазине
автоматически. [Правила зависимостей](../blueprint-starter/src/main/kotlin/pers/yurvnick/reactive/blueprint/starter/InfrastructureErrorClassifiers.kt) · [Проверки типов и опциональных зависимостей](../blueprint-starter/src/test/kotlin/pers/yurvnick/reactive/blueprint/starter/InfrastructureErrorClassifiersTest.kt) · [SQLSTATE PostgreSQL](https://www.postgresql.org/docs/17/errcodes-appendix.html) · [Преобразование исключений Lettuce в Spring Data Redis](https://github.com/spring-projects/spring-data-redis/blob/main/src/main/java/org/springframework/data/redis/connection/lettuce/LettuceExceptionConverter.java).

Чтобы зарегистрировать собственный тип, добавьте бин в конфигурацию приложения. Магазин сводит разные временные сбои
Cassandra к исключению каталога. Оно получает один код для HTTP `503` и журнала Kafka. Для постоянного отказа можно
вернуть `CONFLICT` или `REJECTED`, если повтор тех же данных не устранит причину и команду безопасно отправить в DLQ.

```kotlin
@Bean
fun catalogErrors(): ErrorClassifier = ErrorClassifier { error ->
        (error as? CatalogTemporarilyUnavailable)?.let {
            ErrorClassification(it.code, ErrorKind.UNAVAILABLE)
        }
    }
```

Для нового типа исключения достаточно распознать его и вернуть стабильный код. Значение `null` даёт следующему правилу
возможность проверить
причину. [Конфигурация магазина](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/config/ShopErrorConfiguration.kt) · [REST-ответ с пользовательским кодом](../shopping-app/src/test/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/http/RestErrorsTest.kt) · [Отчёт DLQ и отказ от ack при временном сбое](../shopping-app/src/test/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/kafka/KafkaErrorHandlerTest.kt).

Идентификатор запроса попадает в журнал шагов через Reactor Context. Магазин может настроить уровень отдельных событий,
например `retry: WARN` для `purchase/load-catalog` и `success: INFO` для `purchase/purchase-reply`. Исполнитель
записывает начало шага, результат, повтор или отмену по доступным
сигналам. [Конфигурация журнала](../shopping-app/src/main/resources/application.yml) · [Тесты журнала и корреляции](../blueprint-core/src/test/kotlin/execution/pers/yurvnick/reactive/blueprint/core/ExecutionContractTest.kt).

### Повторы только у явно разрешённых операций

Чтение каталога включает `StepRetry.readOnly`, а фиксация outbox — `StepRetry.idempotent`. Приложение указывает, какой
сбой считать временным. Для записи требуется гарантия от порта, в этом случае она опирается на постоянные ключи и
транзакцию. Стартер по умолчанию разрешает до двух повторов **после первой попытки**, первая пауза составляет 100 мс,
следующие растут, а случайный разброс помогает разнести одновременные повторы. Локальный `recover` вызывается для отказа
своего порта после его повторов. Например, при ошибке саги он заполняет статус оплаты, а следующий шаг дожидается записи
в
журнал. [Настройки стартера](../blueprint-starter/src/main/kotlin/pers/yurvnick/reactive/blueprint/starter/BlueprintAutoConfiguration.kt) · [Политика повторов](../blueprint-core/src/main/kotlin/execution/pers/yurvnick/reactive/blueprint/core/RetryPolicy.kt) · [Контрактные тесты повторов](../blueprint-core/src/test/kotlin/execution/pers/yurvnick/reactive/blueprint/core/PatternRetryContractTest.kt).

**Показать.** Начните с `PurchaseRulesTest`, затем откройте ветку `Review` в `PurchaseChainComponentTest`. Первый тест
проверяет цену и решение. Второй показывает, что ручная проверка не вызывает хранилище. В `StepOperationsTest` отдельно
видно, как контекст возвращается из дочерней ветки и как отмена родителя достигает порта внутри
ветки. [Тест расчёта](../shopping-app/src/test/kotlin/pers/yurvnick/reactive/blueprint/shop/domain/PurchaseRulesTest.kt) · [Тест сценария покупки](../shopping-app/src/test/kotlin/pers/yurvnick/reactive/blueprint/shop/application/PurchaseChainComponentTest.kt) · [Тест сборки шагов](../blueprint-starter/src/test/kotlin/pers/yurvnick/reactive/blueprint/starter/StepOperationsTest.kt).

</details>

---

## 3. Kafka ждёт запись или DLQ, затем подтверждает сообщение

- `@KafkaListener` возвращает `Mono<Void>`. Spring Kafka подписывается на него и подтверждает запись после успешного
  завершения.
- У каждой из двух партиций отдельный потребитель. `max.poll.records=1` и `asyncAcks` сохраняют порядок внутри партиции,
  а повтор в одной партиции оставляет другую свободной.
- Inbox защищает покупку при повторной доставке. Постоянный отказ завершается после ответа брокера о публикации в DLQ.

```mermaid
flowchart LR
    A["Kafka ConsumerRecord"] --> B["Сервис слушателя"]
    B --> C["Delivery как FlowBlock"]
    C --> D["Сервис inbox как FlowBlock"]
    D --> E["Атомарная запись outbox<br/>или обработанный повтор"]
    C -->|"Постоянный отказ"| G["Публикация в DLQ"]
    C -->|"Технический сбой"| H["Повтор текущей записи"]
    E --> F["Финальный блок сервиса"]
    G --> F
    F --> I["Успешный Mono → ack и commit"]
```

<details>
<summary>Разбор и заметки докладчика</summary>

### От байтов Kafka до покупки

1. `KafkaListenerConfiguration` задаёт тип данных для каждого топика. `purchase.commands` читается как`PurchaseCommand`,
   `purchase.results` как `PurchaseResult`. Десериализатор принимает байты и возвращает`KafkaPayload.Decoded` с DTO или
   `KafkaPayload.Malformed`. Последний приводит к `PURCHASE_EVENT_INVALID` и отправке в DLQ. Отправитель передаёт объект
   `KafkaTemplate`, за преобразование в байты отвечает
   `JsonSerializer`. [Фабрики слушателей](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/kafka/KafkaListenerConfiguration.kt) · [Настройка сериализатора](../shopping-app/src/main/resources/application.yml).
2. Обработчик берёт ключ записи за `eventId`. Сценарий команды проверяет ключ и ищет покупку по inbox. Тот же номер
   заказа, артикул и количество дают `DUPLICATE`. Несовместимое содержимое под тем же ключом приводит к
   `PURCHASE_INBOX_CONFLICT`. Для новой команды `PurchaseService.place` запускает покупку и передаёт ключ inbox в
   дочернюю цепочку
   записи. [Хранилище покупки](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/postgres/R2dbcPurchaseStore.kt).
3. Сервис проверки и записи входит в `DeliveryFlow` как блок `apply-once`. Готовый `DeliveryFlow` входит в сервис
   слушателя как блок `inbox-or-dlq`. Его результат — `APPLIED`, `DUPLICATE` или `DEAD_LETTERED` после подтверждения
   брокера. Технический сбой передаётся наружу и запускает повтор текущей записи. Слушатель возвращает `Mono<Void>`, и
   Spring Kafka подтверждает запись по успешному завершению финального
   блока. [Сборка Kafka](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/kafka/PurchaseKafka.kt) · [Контракт Inbox и DeliveryFlow](../blueprint-core/src/main/kotlin/delivery/pers/yurvnick/reactive/blueprint/core/Delivery.kt) · [Асинхронный результат обработчика](https://docs.spring.io/spring-kafka/reference/3.3/kafka/receiving-messages/async-returns.html).

В конфигурации сервиса inbox блок получает исходное сообщение и строит свой DTO через `mapInput`.

```kotlin
val commands = patterns.delivery<KafkaPayload<PurchaseCommand>>(
    "purchase-commands",
    inbox = commandInbox.asBlock("command-inbox").mapInput("apply-once") { delivery ->
        KafkaCommandContext(delivery, delivery.eventId.takeIf { properties.inboxEnabled })
    },
    deadLetters = publisher::publishDeadLetter,
    deadLetterReport = errors::deadLetterReport
)
```

Сервис слушателя добавляет результат доставки в свой DTO и завершает цепочку отдельным блоком.

```kotlin
patterns.service(
    name,
    Step.reply("complete-record") { context: KafkaDeliveryContext<T> -> checkNotNull(context.result) },
    delivery.asBlock("inbox-or-dlq")
        .inState("deliver-record", KafkaDeliveryContext<T>::delivery) { context, result ->
            context.copy(result = result)
        }
)
```

```kotlin
@KafkaListener(
    topics = [COMMANDS],
    groupId = "blueprint-purchase-commands",
    containerFactory = "purchaseCommandListenerFactory"
)
fun command(
    record: ConsumerRecord<String, KafkaPayload<PurchaseCommand>>,
    consumer: Consumer<*, *>
): Mono<Void> = consume(commands, record, consumer)
```

### Порядок и повторы

`AckMode.MANUAL` с `asyncAcks` позволяет подтверждать запись по завершении реактивного результата. Spring Kafka
приостанавливает выдачу новых записей конкретному потребителю до фиксации смещений предыдущей выборки. При
`max.poll.records=1` это сохраняет порядок внутри его партиции. `SHOP_KAFKA_PARTITIONS` задаёт размер топиков и нижнюю
границу числа потребителей для каждой группы. По умолчанию у топика команд и у топика результатов по две партиции. При
отдельном потребителе на партицию повтор в одной партиции не удерживает соседнюю. Для уже созданных топиков укажите
число не ниже фактического
размера. [Конфигурация контейнера](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/kafka/KafkaListenerConfiguration.kt) · [Распределение партиций в Spring Kafka](https://docs.spring.io/spring-kafka/reference/3.3/kafka/receiving-messages/message-listener-container.html) · [Поведение при асинхронных подтверждениях](https://docs.spring.io/spring-kafka/reference/3.3/kafka/receiving-messages/ooo-commits.html).

Тайм-аут одной попытки составляет 15 секунд. Ошибка хранилища или публикации DLQ оставляет текущий `Mono` без успешного
завершения. Повтор с паузой в одну секунду происходит внутри обработки той же записи. После успешной попытки контейнер
подтверждает исходную запись. При отзыве партиции подписка активной записи отменяется вместе с ожиданием или повтором.
Если запись в базе или публикация в DLQ уже произошли, а смещение ещё не зафиксировано, возможна повторная доставка с
тем же
`eventId`. [Адаптер Kafka](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/kafka/PurchaseKafka.kt) · [Отмена при отзыве партиции](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/kafka/KafkaInFlightDeliveries.kt).

**Что показать.** В `PatternBlockCompositionTest` отдельно задерживаются транзакция outbox и подтверждение DLQ. До
соответствующего сигнала финальный блок не запускается. Журнал подтверждает, что глубоко вложенные блоки получили общий
исполнитель и correlation ID. При технической ошибке финал и DLQ не вызываются. Сквозные проверки сверяют смещение Kafka
до подтверждения DLQ и проверяют независимость соседней партиции при
повторе. [Тесты композиции](../blueprint-starter/src/test/kotlin/pers/yurvnick/reactive/blueprint/starter/PatternBlockCompositionTest.kt) · [Контракты доставки](../blueprint-core/src/test/kotlin/delivery/pers/yurvnick/reactive/blueprint/core/DeliveryContractsTest.kt) · [Сквозные проверки](../shopping-app/src/integrationTest/kotlin/pers/yurvnick/reactive/blueprint/shop/integration/PurchaseIntegrationTest.kt).

</details>

---

## 4. Transactional outbox сохраняет событие вместе с покупкой

Если процесс завершится после записи заказа и до отправки в Kafka, отдельный вызов публикации потеряется. Outbox хранит
намерение отправить событие в той же транзакции PostgreSQL. Отправитель позже публикует сохранённую запись.

**До.** В учебном примере запись и отправка выполняются в двух системах друг за другом.

```kotlin
store.save(purchase).flatMap { saved ->
    publish(eventFor(saved)).thenReturn(saved)
}
```

**После.** Магазин передаёт фабрике атомарную запись и функцию построения события. Это фрагмент текущей конфигурации без
настройки
повторов. [ShopConfiguration.kt](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/config/ShopConfiguration.kt)

```kotlin
val outbox = patterns.outboxResult(
    commit = { confirmed: ConfirmedPurchase, event: OutboxEvent<PurchaseResult> ->
        store.complete(confirmed.purchase, confirmed.inboxId, event)
    },
    eventFor = { confirmed ->
        val result = PurchaseResult(confirmed.purchase)
        OutboxEvent(result.eventId, result)
    }
)
```

<details>
<summary>Разбор и заметки докладчика</summary>

**Когда применять.** Каждое зафиксированное изменение должно в итоге породить событие для другой системы. Отложенная
публикация подходит, когда клиенту достаточно подтверждения локальной транзакции. Для гарантии нужна атомарная запись в
самом
адаптере. [TransactionalOutboxResult и OutboxRelay](../blueprint-core/src/main/kotlin/delivery/pers/yurvnick/reactive/blueprint/core/TransactionalOutbox.kt)

1. В `purchaseService` шаг `store-if-confirmed` запускает дочернюю цепочку `store-purchase` с блоком `atomic-outbox`.
   Блок `build-event` формирует событие один раз на подписку. Блок `commit-domain-and-event` передаёт тот же объект при
   повторе записи. В ответе `PurchaseWrite.applied` отличает новую покупку от уже
   известной. [ShopConfiguration.kt](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/config/ShopConfiguration.kt), [DTO покупки](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/dto/PurchaseDtos.kt)
2. Внутри общего `commit` адаптер пишет `shop_inbox` для команды Kafka, `shop_purchase` и `shop_outbox` для новой
   покупки. Вставки inbox и покупки используют вложенную транзакцию с точкой сохранения. Если нарушена уникальность,
   адаптер откатывает эту вставку и в той же общей транзакции сверяет существующую запись. Ошибка вставки outbox выходит
   из `commit` и откатывает покупку вместе с
   inbox. [R2dbcPurchaseStore.kt](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/postgres/R2dbcPurchaseStore.kt), [PostgresTransactions.kt](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/postgres/PostgresTransactions.kt)
3. `PurchaseOutboxWorker` запускает отправку до 100 сохранённых событий. Хранилище выбирает записи с `sent = false` в
   порядке `sequenceNo`. Для каждой записи relay выполняет блоки `publish → mark-sent → published-event-id`. Первый блок
   ждёт ответа Kafka, второй фиксирует отметку. Повтор временной ошибки `mark-sent` касается только
   отметки. [Настройка публикации](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/kafka/PurchaseKafka.kt), [реализация relay](../blueprint-core/src/main/kotlin/delivery/pers/yurvnick/reactive/blueprint/core/TransactionalOutbox.kt)
4. Если процесс остановится между ответом брокера и фиксацией `sent`, следующая выборка снова увидит запись и может
   опубликовать её с тем же ключом. Это доставка как минимум один раз. Обработчик `purchase.results` записывает проекцию
   по стабильному `eventId` и проверяет совпадение данных при повторе. Для нескольких экземпляров relay понадобится
   распределение записей или право на обработку, закреплённое за
   экземпляром. [Порт PendingOutbox](../blueprint-core/src/main/kotlin/delivery/pers/yurvnick/reactive/blueprint/core/TransactionalOutbox.kt), [запись проекции результата](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/postgres/R2dbcPurchaseStore.kt)

Отметка об отправке настраивается отдельно. `relay.asBlock` остаётся потоковым при вложении. Финал формирует результат
для каждого отправленного события.

```kotlin
val relay = patterns.relay(
    store, publish = publisher::publishResult,
    markSentRetry = StepRetry.idempotent { it is TransientDataAccessException })
val service = patterns.service<OutboxDrainContext, String>(
    "publish-outbox",
    Step.reply("confirm-published-event") { context -> checkNotNull(context.eventId) },
    relay.asBlock("outbox-relay").inState("drain-outbox", OutboxDrainContext::limit) { context, eventId ->
        context.copy(eventId = eventId)
    }
)
```

**Что показать.** В `PatternBlockCompositionTest` сервис публикации с вложенным relay сам подключён к другому сервису
как потоковый блок. Тест ждёт брокер, затем отметку, затем запрашивает второй идентификатор. В сквозном тесте конфликта
`eventId` ошибка откатывает покупку и inbox. После снятия конфликта покупка проходит с тем же
`inboxId`. [Тесты композиции](../blueprint-starter/src/test/kotlin/pers/yurvnick/reactive/blueprint/starter/PatternBlockCompositionTest.kt) · [Контракты relay](../blueprint-core/src/test/kotlin/delivery/pers/yurvnick/reactive/blueprint/core/DeliveryContractsTest.kt) · [Сквозная проверка отката](../shopping-app/src/integrationTest/kotlin/pers/yurvnick/reactive/blueprint/shop/integration/PurchaseIntegrationTest.kt).

</details>

---

## 5. Сага оплаты и компенсации

Резерв хранится в Cassandra, деньги и журнал оплаты — в PostgreSQL. Сага выполняет три действия по порядку и запоминает,
какие из них можно отменить.

```kotlin
return patterns.saga(
    "shop-checkout",
    SagaStep(
        apply = FlowBlock.effect("reserve-product", call = inventory::reserve),
        compensate = FlowBlock.effect("undo-reserve-product", call = inventory::release)
    ),
    SagaStep(
        apply = FlowBlock.effect("authorize-payment", retry = safeWalletWrite, call = wallet::authorize),
        compensate = FlowBlock.effect(
            "undo-authorize-payment",
            retry = safeWalletWrite,
            call = wallet::cancelAuthorization
        )
    ),
    SagaStep(
        apply = FlowBlock.effect("capture-payment", retry = safeWalletWrite, call = wallet::capture)
    )
)
```

<details>
<summary>Разбор и заметки докладчика</summary>

**Когда применять.** Сага подходит, если операция затрагивает несколько хранилищ, каждое действие фиксируется отдельно и
для уже выполненных действий есть предметная компенсация. Здесь компенсация снимает резерв или возвращает авторизованную
сумму в доступный остаток. Для атомарной записи покупки и outbox в одном PostgreSQL хватает локальной транзакции со
слайда 4.

В конфигурации оплаты `Step.use` передаёт подготовленный платёж блоку саги. Успех обогащает контекст через `paid`, а
`recoverSaga` переводит известный исход отказа в состояние, которое запишет следующий
шаг. [Сборка оплаты](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/config/CheckoutConfiguration.kt).

```kotlin
Step.use(
    "run-saga",
    block = saga.asBlock("payment-saga"),
    input = { context -> checkNotNull(context.payment) },
    recover = steps::recoverSaga,
    enrich = steps::paid
),
Step.writeEffect("finish-payment", action = steps::finishPayment)
```

1. `CheckoutService` проверяет поля команды перед чтением покупки. После чтения `prepareCheckout` проверяет номер
   заказа, артикул, количество и сумму обычным Kotlin-кодом. Затем `journal.claim` пытается вставить запись `RUNNING` с
   уникальным `orderId`. При повторном запросе `requireClaim` бросает `StateConflict` с кодом
   `CHECKOUT_ALREADY_STARTED`. [Сценарий оплаты](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/application/checkout/CheckoutService.kt) · [Миграция PostgreSQL](../shopping-app/src/main/resources/db/postgres/schema.sql)
2. `reserve-product` вызывает `ReactiveCassandraOperations.insert` с `IF NOT EXISTS`. Это условная запись Cassandra, или
   LWT. Повтор с тем же заказом и составом подтверждает действующий резерв. Изменённый состав или уже снятый резерв
   приводят к `RESERVATION_CONFLICT`. `release` условно меняет `RESERVED` на `RELEASED`. Повторное снятие уже снятого
   резерва завершается
   успешно. [Адаптер резерва](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/cassandra/CassandraReservations.kt)
3. `authorize-payment` в одной транзакции записывает авторизацию и уменьшает доступный остаток через
   `R2dbcEntityOperations`. Условие обновления проверяет прежний остаток и защищает от потери параллельного изменения.
   Повтор авторизации сверяет заказ, кошелёк, сумму и состояние платежа. `capture-payment` переводит авторизацию в
   `CAPTURED`. Для идемпотентных операций кошелька конфигурация разрешает повтор при
   `TransientDataAccessException`. [Адаптер кошелька](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/postgres/PostgresCheckout.kt) · [Конфигурация саги](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/config/CheckoutConfiguration.kt)
4. При `SagaRejected` библиотека запускает компенсации подтверждённых действий в обратном порядке. Если в кошельке
   недостаточно средств, транзакция авторизации откатывается, а сага снимает резерв. Если списание подтверждённо
   отклонено после успешной авторизации, сага сначала отменяет авторизацию, затем снимает резерв. При ошибке компенсации
   она продолжает остальные действия и добавляет причины в
   `FlowFailure`. [Движок саги](../blueprint-core/src/main/kotlin/process/pers/yurvnick/reactive/blueprint/core/Saga.kt)
5. Потеря ответа после попытки списания оставляет исход неизвестным. Сага ставит отметку `RECONCILIATION_REQUIRED`. Уже
   зафиксированные изменения остаются в хранилищах, где их можно сверить. Ошибка компенсации `COMPENSATION_INCOMPLETE`
   также требует сверки. Блок `finish-payment` записывает итог в журнал до ответа. HTTP возвращает `200` для `PAID`,
   `409` для `COMPENSATED` и `503`, когда нужна сверка. Журнал позволяет прочитать статус по `GET /shop/checkout/{id}`.
   Список выполненных действий живёт в памяти до завершения подписки. Для восстановления саги после падения понадобился
   бы журнал каждого шага. Маршрут сверки из следующего слайда восстанавливает проекцию покупки. Исход оплаты выясняют
   по журналу, платежу и
   резерву. [Маршруты HTTP](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/http/WorkflowRoutesConfiguration.kt)

**Что показать.** В `CheckoutComponentTest` откройте ветку с подтверждённым отказом списания и список `expected`.
Сравните с веткой неизвестного исхода. В `CheckoutValidationTest` вызовите `prepareCheckout` без Reactor. В
`ProcessContractsTest` покажите, как одна неудачная компенсация оставляет запись в диагностике, а остальные выполняются.
Сквозной тест «при отказе кошелька оплата снимает резерв в Cassandra» проверяет HTTP 409, код`WALLET_FUNDS_INSUFFICIENT`
и фактический статус
`RELEASED`. [Компонентный тест](../shopping-app/src/test/kotlin/pers/yurvnick/reactive/blueprint/shop/application/checkout/CheckoutComponentTest.kt) · [Юнит-тест проверок](../shopping-app/src/test/kotlin/pers/yurvnick/reactive/blueprint/shop/application/checkout/CheckoutValidationTest.kt) · [Контракт саги](../blueprint-core/src/test/kotlin/process/pers/yurvnick/reactive/blueprint/core/ProcessContractsTest.kt) · [Интеграционный тест](../shopping-app/src/integrationTest/kotlin/pers/yurvnick/reactive/blueprint/shop/integration/PurchaseIntegrationTest.kt)

</details>

---

## 6. Чтение каталога, фоновые задания и восстановление данных

- **Cache-aside** читает карточки из Redis и сокращает обращения к Cassandra.
- **Асинхронное задание** позволяет выдать `202` после записи команды в PostgreSQL.
- **Polling** даёт клиенту короткое окно ожидания статуса задания.
- **Batch** возвращает результат каждой покупки в пакете. Одновременно выполняется до четырёх операций.
- **Reconciliation** исправляет проекцию результата покупки с проверкой версии строки.

<details>
<summary>Разбор и заметки докладчика</summary>

### Cache-aside для карточек товара

**Зачем.** Каталог читается при каждой покупке. Если магазин допускает короткую задержку обновления цены, повторные
запросы по одному SKU можно обслуживать из кэша.

1. `ShopConfiguration` отдаёт покупке готовый блок `CacheAside.asBlock`. Блок читает `shop:catalog:v1:<sku>` через
   реактивный адаптер Redis. При попадании сразу отдаёт `CatalogItem`.
2. При промахе библиотека вызывает `source::item`. Если Cassandra вернула карточку, библиотека дожидается её записи в
   Redis и передаёт сценарию. Пустое чтение передаётся дальше, где `validateCatalog` формирует `PRODUCT_UNKNOWN`.
3. TTL карточки после записи задаёт `SHOP_CATALOG_CACHE_TTL`, по умолчанию `30s`. Настройка `sourceReadRetry` разрешает
   повтор при `CatalogTemporarilyUnavailable`. Ошибка чтения или записи кэша прерывает цепочку. В Cassandra идут при
   промахе Redis.

Бин `cachedPurchaseCatalog` возвращает `FlowBlock<String, CatalogItem>`. В цепочке покупки `Step.useOptional` передаёт
ему артикул и сохраняет найденную карточку в
контексте. [Сборка каталога и покупки](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/config/ShopConfiguration.kt).

```kotlin
patterns.cacheAside(
    port, source::item, recoverable = { false },
    sourceReadRetry = StepRetry.readOnly { it is CatalogTemporarilyUnavailable })
    .asBlock("catalog-cache")
```

**Что показать.** Первая покупка заполняет кэш, вторая получает сохранённую цену после изменения карточки в Cassandra.
Тест проверяет TTL и ускоряет истечение ключа. Следующая покупка получает новую цену. В двух других тестах контейнер
Redis ставится на паузу. REST отвечает `503` с кодом `REDIS_TEMPORARILY_UNAVAILABLE`, а Kafka повторяет текущую запись
без подтверждения и отправки в DLQ. После восстановления Redis сценарий сохраняет покупку, и Kafka фиксирует
смещение. [Адаптер Redis](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/redis/RedisCatalogCache.kt) · [Интеграционные тесты Redis](../shopping-app/src/integrationTest/kotlin/pers/yurvnick/reactive/blueprint/shop/integration/PurchaseIntegrationTest.kt).

```bash
./gradlew :shopping-app:integrationTest --tests '*PurchaseIntegrationTest.*Redis*'
```

**Граница.** Одновременные промахи могут вызвать несколько чтений одного SKU. Когда при каждой покупке нужна
гарантированно актуальная цена, уместно читать её из источника непосредственно перед записью. В `ProcessContractsTest`
покажите общий контракт библиотеки, например как отдельная политика разрешает обратиться к источнику и при сбое кэша. В
магазине выбрана политика передачи сбоя
вызывающему. [CacheAside](../blueprint-core/src/main/kotlin/process/pers/yurvnick/reactive/blueprint/core/CacheAside.kt) · [ShopConfiguration](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/config/ShopConfiguration.kt) · [ProcessContractsTest](../blueprint-core/src/test/kotlin/process/pers/yurvnick/reactive/blueprint/core/ProcessContractsTest.kt).

### Асинхронный HTTP и аренда задания

**Зачем.** Клиенту нужно быстро узнать, что команда принята, а покупка может оформиться позже. Запись в очереди
позволяет взять задание после перезапуска приложения.

1. `POST /shop/orders/async` валидирует команду и передаёт её блоку `tasks.asBlock(...)`. Блок получает ID после вставки
   `PENDING` в PostgreSQL. WebFlux возвращает `202` с `Location: /shop/tasks/{id}`. Маршрут чтения по этой ссылке
   использует `tasks.statusBlock(...)`.
2. `PurchaseWorker` вызывает `claim(now, now + 30_000)`. Адаптер читает кандидата и обновляет его условно, пока запись
   доступна. Одно обновление даёт `RUNNING` и новый токен аренды. Второй обработчик получает пустой результат, если
   первый уже успел забрать ту же запись.
3. Обработчик отводит сценарию покупки 10 секунд. При готовом результате он сохраняет `SUCCEEDED`, при `InvalidCommand`
   записывает `FAILED` с `FailureReport`. После временного сбоя запись остаётся `RUNNING` до окончания аренды. `finish`
   проверяет токен в условии `UPDATE`, чтобы устаревший обработчик не перезаписал чужой результат.

**Граница.** Истечение аренды допускает повтор запуска сценария. Поэтому запись покупки опирается на уникальный заказ и
идемпотентный порт. Повтор `POST /shop/orders/async` может создать отдельное задание с новым ID. В`ProcessContractsTest`
покажите, что квитанция ждёт ответа очереди. В `PurchaseIntegrationTest` найдите два сценария после `202`, с успехом и
сохранённой
ошибкой. [ShopRoutes](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/http/ShopRoutes.kt) · [AsyncTasks](../blueprint-core/src/main/kotlin/process/pers/yurvnick/reactive/blueprint/core/AsyncTasks.kt) · [PurchaseWorker](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/application/PurchaseWorker.kt) · [R2dbcPurchaseTasks](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/postgres/R2dbcPurchaseTasks.kt) · [ProcessContractsTest](../blueprint-core/src/test/kotlin/process/pers/yurvnick/reactive/blueprint/core/ProcessContractsTest.kt) · [PurchaseIntegrationTest](../shopping-app/src/integrationTest/kotlin/pers/yurvnick/reactive/blueprint/shop/integration/PurchaseIntegrationTest.kt)

### Polling со сроком ожидания

**Зачем.** Клиент может сразу получить `PENDING` или `RUNNING`, но иногда ему удобнее одним запросом дождаться конечного
результата короткого задания. Для этого есть `GET /shop/tasks/{id}/await`.

1. Маршрут читает текущий статус готовым блоком `tasks.statusBlock(...)`. Если задания нет, маршрут возвращает `404`.
   Для `SUCCEEDED` или `FAILED` он сразу возвращает статус.
2. Для открытого задания `Polling.asBlock` использует тот же блок чтения. Первое обращение происходит сразу, между
   последующими чтениями проходит 150 мс. На цикл опроса отведено две секунды, включая чтения, паузы и повторы в блоке
   чтения.
3. При таймауте отдельный шаг делает одно финальное чтение и возвращает свежий статус. Начальное и финальное чтения
   находятся за пределами двухсекундного бюджета опроса.

**Что показать.** Тест рабочего сервиса переводит реактивные часы через дедлайн, проверяет отмену зависшего чтения и
единственное финальное чтение. Отдельная проверка передаёт сбой чтения вызывающему. Завершение HTTP-запроса ограничивает
ожидание клиента, а фоновый обработчик продолжает работу с заданием. В библиотечном тесте повторы также расходуют бюджет
опроса. [Сборка опроса](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/http/PurchaseTaskStatusService.kt) · [Компонентный тест](../shopping-app/src/test/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/http/PurchaseTaskStatusServiceTest.kt) · [Контракт повторов](../blueprint-core/src/test/kotlin/execution/pers/yurvnick/reactive/blueprint/core/PatternRetryContractTest.kt).

### Batch с частичным результатом

**Зачем.** При импорте независимых покупок клиенту нужен результат каждой строки. Например, неверное количество в одной
команде оставляет соседним командам возможность оформиться.

```kotlin
val batch = patterns.batch().asBlock(
    "purchase-batch",
    concurrency = 4,
    idFor = { row: IndexedValue<PurchaseCommand> -> (row.index + 1).toString() },
    operation = purchases.asBlock("place-purchase", IndexedValue<PurchaseCommand>::value)
)
val imports = patterns.service<PurchaseBatchContext, BatchReply>(
    name = "import-purchases",
    blocks = listOf(
        Step.validate("check-size", batchSteps::validate),
        Step.use("process-batch", batch, input = { it.request.purchases.withIndex() }) { context, outcomes ->
            context.copy(outcomes = outcomes)
        }
    ),
    result = Step.reply("batch-reply", batchSteps::reply)
)
```

1. `BatchSizeValidator` допускает от 1 до 50 команд. `withIndex()` даёт номер строки, а `purchases.asBlock` подключает
   тот же сервис покупки, который используют другие входы. Цепочка каждой покупки проверяет поля отдельно.
2. `IndependentResults` запускает операции через `flatMapSequential`. Число одновременных подписок ограничено,
   результаты выходят в порядке входных строк. Успех даёт `Outcome.Accepted`, ошибка даёт `Outcome.Rejected` с ID строки
   и кадрами. Пустой ответ превращается в `VALUE_REQUIRED`.
3. HTTP-ответ делит успешные результаты на `accepted` и `review`, отклонённые строки возвращаются в `rejected`.

**Граница.** Порядок отчёта сохраняется, а побочные эффекты могут завершаться в разном порядке. Метод держит весь отчёт
в памяти, поэтому лимит пакета важен. В `ExecutionContractTest` покажите проверку предела параллелизма, порядка и
пустого результата. В сквозном тесте пакет с книгой, некорректным количеством и камерой даёт по одному результату
каждого
вида. [IndependentResults](../blueprint-core/src/main/kotlin/process/pers/yurvnick/reactive/blueprint/core/IndependentResults.kt) · [WorkflowRoutesConfiguration](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/http/WorkflowRoutesConfiguration.kt) · [ExecutionContractTest](../blueprint-core/src/test/kotlin/execution/pers/yurvnick/reactive/blueprint/core/ExecutionContractTest.kt) · [PurchaseIntegrationTest](../shopping-app/src/integrationTest/kotlin/pers/yurvnick/reactive/blueprint/shop/integration/PurchaseIntegrationTest.kt)

### Как соединить cache-aside и сагу внутри batch

**Задача.** Для каждой строки импорта взять цену, провести резерв и оплату и вернуть отдельный результат. Если платёж
отклонён, нужно отменить действия этой строки. Если товара нет, оплата этой строки не начинается.

```mermaid
flowchart LR
    A["Пакет покупок"] --> B["batch<br/>до двух подписок"]
    B --> C["Сервис строки<br/>cache-aside → saga → итог"]
    C -->|"Успех"| D["Сумма покупки"]
    C -->|"Отказ оплаты"| E["Компенсации саги"]
    C -->|"Товар отсутствует"| F["Пустой результат строки"]
    D --> G["Отчёт в порядке входа"]
    E --> G
    F --> G
```

Фрагмент компонентного теста показывает, как два паттерна входят в сервис строки, который затем передаётся в batch как
блок. В рабочем HTTP-импорте строка оформляет покупку через каталог и outbox. Оплату магазин запускает отдельным
запросом `POST /shop/checkout`.

```kotlin
val purchase = recipes.service(
    "purchase",
    FlowBlock.sync<Purchase, Long>("total") { checkNotNull(it.unitPrice) * it.quantity },
    cache.asBlock("catalog-cache").inState("load-price", Purchase::sku) { state, price ->
        state.copy(unitPrice = price)
    },
    saga.asBlock("pay")
)
val batch = recipes.batch().asBlock(
    "batch",
    concurrency = 2,
    idFor = Purchase::id,
    operation = purchase.asBlock("process-purchase")
)
```

**Что показать.** Тест удерживает первую оплату, запускает соседнюю строку с отказом и проверяет обратный порядок
компенсаций. Повторное чтение книги использует заполненный кэш. Для неизвестного артикула batch фиксирует
`VALUE_REQUIRED`. Когда первая оплата завершается, отчёт приходит в исходном порядке, а записи всех вложенных блоков
содержат один correlation
ID. [Код композиционного теста](../blueprint-starter/src/test/kotlin/pers/yurvnick/reactive/blueprint/starter/ProcessPatternBlockCompositionTest.kt).

### Reconciliation с проверкой версии

**Зачем.** Покупка хранится в PostgreSQL. Проекция результата появляется отдельно, после приёма Kafka-события. Если
проекция отсутствует или устарела, её можно восстановить по сохранённой покупке.

1. `POST /shop/results/reconcile` передаёт номер заказа и флаг `dryRun` в готовый блок `reconcile.asBlock(...)`. Блок
   читает покупку как источник истины и независимо читает проекцию с номером `revision`.
2. Совпадение даёт `MATCHED`, расхождение в `dryRun` даёт `DIFF_FOUND`. Пробный режим только сравнивает снимки. При
   исправлении блок передаёт адаптеру прочитанную версию.
3. Для пропавшей строки адаптер получает версию `0` и пробует вставку. Если другой процесс уже вставил эту строку,
   уникальный ключ защищает запись. Для существующей строки адаптер обновляет её только по прочитанному `revision` и
   увеличивает версию. Успешная вставка или условное обновление даёт `REPAIRED`, конфликт версии даёт `VERSION_CHANGED`.

Один блок получает запрос целиком. Финальная функция преобразует итог сверки в DTO ответа.

```kotlin
val reconcile = patterns.reconciliation(/* порты чтения и записи */)
    .asBlock("compare-and-repair", key = ReconcileRequest::orderId, dryRun = ReconcileRequest::dryRun)
val reconcilePurchase = patterns.service(
    name = "reconcile-purchase-result",
    result = reconcile.inState("reconciliation-reply", input = { it }) { _, outcome -> ReconcileReply(outcome) }
)
```

**Что показать.** Сквозной тест сначала запускает `dryRun` для отсутствующей проекции и проверяет, что запись
по-прежнему отсутствует. Для устаревшей проекции он сверяет содержимое строки и её ревизию после пробного запуска.
Запуск с исправлением восстанавливает проекцию, а следующая сверка возвращает `MATCHED`. `ProcessContractsTest` отдельно
моделирует смену версии во время
сверки. [Маршрут сверки](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/http/WorkflowRoutesConfiguration.kt) · [Контракт сверки](../blueprint-core/src/test/kotlin/process/pers/yurvnick/reactive/blueprint/core/ProcessContractsTest.kt) · [Интеграционный тест магазина](../shopping-app/src/integrationTest/kotlin/pers/yurvnick/reactive/blueprint/shop/integration/PurchaseIntegrationTest.kt).

</details>

---

## 7. Сквозное демо асинхронной покупки

Оформляем покупку двух книг, дожидаемся результата задания, находим событие в Kafka и сверяем проекцию с покупкой в
режиме `dry-run`.

```mermaid
flowchart TD
    POST["POST /shop/orders/async<br/>validate-command и enqueue-task"] --> TASK["PostgreSQL: shop_task"]
    TASK -->|"ID задания"| ACCEPT["202 Accepted и Location"]
    TASK --> WORKER["purchase-worker<br/>claim-task и place-purchase"]
    WORKER --> WRITE["atomic-outbox<br/>покупка и событие в одной транзакции"]
    WRITE --> FINISH["finish-task<br/>SUCCEEDED"]
    ACCEPT --> WAIT["GET /shop/tasks/{id}/await<br/>statusBlock и Polling.asBlock"]
    FINISH --> WAIT
    WRITE --> RELAY["OutboxRelay.asBlock<br/>read-pending и publish"]
    RELAY --> KAFKA["Kafka: purchase.results"]
    KAFKA -->|"Подтверждение брокера"| MARK["mark-sent"]
    KAFKA --> PROJECT["save-result<br/>проекция в PostgreSQL"]
    WRITE --> DRY["POST /shop/results/reconcile<br/>compare-and-repair с dryRun=true"]
    PROJECT --> DRY
```

### Запустить всё демо одним тестом

Выполните из корня проекта с JDK 21 и запущенным Docker. Testcontainers поднимет PostgreSQL, Cassandra, Kafka и Redis
для теста.

```bash
./gradlew :shopping-app:integrationTest --tests 'pers.yurvnick.reactive.blueprint.shop.integration.PurchaseIntegrationTest.asyncPurchaseToKafkaAndDryRun'
```

Тест отправляет `PurchaseCommand` в `POST /shop/orders/async`, проверяет `202 Accepted` и ждёт `SUCCEEDED` через`/await`
по адресу из `Location`. Затем он читает `PurchaseResult` из топика `purchase.results`, дожидается проекции по HTTP и
проверяет отметку об отправке в outbox. В конце тест вызывает сверку с `dryRun=true`, получает `MATCHED` и сравнивает
всю строку проекции в PostgreSQL, включая `revision`, до и после
запроса. [Код сквозного теста](../shopping-app/src/integrationTest/kotlin/pers/yurvnick/reactive/blueprint/shop/integration/PurchaseIntegrationTest.kt).

### Показать, что происходит при сбое Kafka

```bash
./gradlew :shopping-app:integrationTest --tests 'pers.yurvnick.reactive.blueprint.shop.integration.PurchaseIntegrationTest.asyncPurchaseRecoversFromKafkaOutage'
```

Тест дожидается пустой очереди outbox, приостанавливает Kafka-контейнер и оформляет покупку через
`POST /shop/orders/async`. Задание переходит в `SUCCEEDED`. После ошибки реальной отправки в PostgreSQL остаётся запись
outbox с `sent=false`, а проекции ещё нет. Когда Kafka возобновляет работу, relay отправляет событие из той же записи.
Тест читает `PurchaseResult` из `purchase.results`, проверяет `sent=true` и дожидается проекции. Затем он повторно
отправляет то же сообщение, ждёт подтверждения смещения и проверяет, что для заказа сохранилась одна строка проекции с
прежней
ревизией. [Код теста восстановления](../shopping-app/src/integrationTest/kotlin/pers/yurvnick/reactive/blueprint/shop/integration/PurchaseIntegrationTest.kt).

### Показать повторную доставку при сбое отметки outbox

```bash
./gradlew :shopping-app:integrationTest --tests 'pers.yurvnick.reactive.blueprint.shop.integration.PurchaseIntegrationTest.outboxRepublishesAfterMarkSentFailure'
```

Kafka принимает первую публикацию, и обработчик сохраняет проекцию. Временное ограничение в PostgreSQL отклоняет запись
`sent=true` для тестового заказа. Outbox сохраняет `sent=false`, и relay сам отправляет событие ещё раз. Тест читает из
Kafka два сообщения с одним ключом и `eventId` и с разными смещениями. После снятия ограничения тест дожидается
`sent=true` и подтверждения смещений. В PostgreSQL остаётся одна строка проекции с прежней ревизией. Так работает
доставка как минимум один раз с идемпотентной
обработкой. [Код теста повторной доставки](../shopping-app/src/integrationTest/kotlin/pers/yurvnick/reactive/blueprint/shop/integration/PurchaseIntegrationTest.kt).

<details>
<summary>Разбор и заметки докладчика</summary>

### Подготовить окружение

Выполните из корня проекта с JDK 21 и Docker. Вторая команда применяет схему Cassandra и добавляет товары для показа.
После запуска приложения откройте второй терминал. Следующие четыре группы команд выполняются по порядку в одной сессии
Bash с `curl` и `jq`.

```bash
docker compose -f infra/compose.yaml up -d --wait postgres cassandra kafka redis
docker compose -f infra/compose.yaml run --rm cassandra-init
./gradlew :shopping-app:bootRun
```

[Инструкция запуска и настройки](../README.md) · [Набор HTTP-запросов](../examples/http/shop.http).

### 1. Зарегистрировать покупку

Создайте новый `orderId` для каждого прогона. `validate-command` проверяет поля, затем `AsyncTasks.asBlock` сохраняет
задание. Покажите `202 Accepted` и `Location` в заголовках. Поле `statusUrl` в теле содержит тот же относительный путь с
ID задания. К этому моменту очередь уже приняла
команду. [Маршрут регистрации](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/http/ShopRoutes.kt).

```bash
BASE=http://127.0.0.1:8080
ORDER="talk-async-$(date +%s)-$$"
EVENT_ID="purchase-completed-$ORDER"
RECEIPT=$(curl -fsS -D /dev/stderr "$BASE/shop/orders/async" \
  -H 'Content-Type: application/json' \
  --data "$(jq -nc --arg order "$ORDER" '{orderId:$order,sku:"book",quantity:2}')")
TASK_PATH=$(jq -er '.statusUrl' <<<"$RECEIPT")
jq . <<<"$RECEIPT"
```

### 2. Дождаться результата задания

`purchase-worker` забирает задачу, запускает сервис покупки и записывает итог в очередь. Внутри покупки `atomic-outbox`
сохраняет покупку и событие одной транзакцией. Маршрут `/await` читает статус и запускает опрос для открытого задания.
По истечении двух секунд он отменяет текущее чтение и делает один свежий запрос статуса. Покажите `SUCCEEDED` с суммой
`3000` в минимальных денежных единицах. Публикация outbox идёт отдельно от обновления статуса
задания. [Цепочка worker](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/config/PurchaseWorkerConfiguration.kt) · [Транзакционный блок покупки](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/config/ShopConfiguration.kt) · [Сервис ожидания](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/http/PurchaseTaskStatusService.kt).

```bash
STATUS=
for attempt in {1..10}; do
  STATUS=$(curl -fsS --max-time 5 "$BASE$TASK_PATH/await") || break
  jq -c '{state,result,failure}' <<<"$STATUS"
  case "$(jq -er '.state' <<<"$STATUS")" in
    SUCCEEDED|FAILED) break ;;
  esac
  sleep 0.3
done
test -n "$STATUS" &&
  jq -e --arg order "$ORDER" \
    '.state == "SUCCEEDED" and .result.orderId == $order and .result.totalMinor == 3000' \
    <<<"$STATUS"
```

Корректный результат последней проверки — `true`. Если задание завершилось с `FAILED`, поле `failure` покажет код и
кадры цепочки.

### 3. Найти событие в Kafka и дождаться проекции

`OutboxRelay.asBlock` читает событие из outbox, публикует его и после подтверждения брокера пишет `sent`. Потребитель
`purchase.results` проверяет ключ и сохраняет проекцию в PostgreSQL. Отдельный консольный consumer читает историю и
оставляет событие с ключом текущего заказа, даже если relay успел отправить его до запуска команды. CLI заканчивает
чтение после восьми секунд без новых сообщений и может вывести сообщение о таймауте. Искомая строка содержит Kafka key и
JSON с тем же
заказом. [Блок relay](../blueprint-core/src/main/kotlin/delivery/pers/yurvnick/reactive/blueprint/core/TransactionalOutbox.kt) · [Конфигурация публикации и приёма](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/kafka/PurchaseKafka.kt).

```bash
docker compose -f infra/compose.yaml exec -T kafka \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic purchase.results --from-beginning \
  --consumer-property enable.auto.commit=false \
  --timeout-ms 8000 --property print.key=true --property 'key.separator=|' </dev/null |
  awk -F '[|]' -v key="$EVENT_ID" '$1 == key && !found { print; found=1 } END { if (!found) exit 1 }'

PROJECTION=
for attempt in {1..10}; do
  if PROJECTION=$(curl -fs --max-time 3 "$BASE/shop/results/$EVENT_ID"); then
    break
  fi
  sleep 1
done
test -n "$PROJECTION" &&
  jq -e --arg order "$ORDER" \
    'select(.purchase.orderId == $order and .purchase.totalMinor == 3000)' <<<"$PROJECTION"
```

Сразу после публикации проекция может ещё отсутствовать. Перед сверкой дождитесь, чтобы `GET` вернул JSON покупки.
Идентификатор задания связывает `POST` и `/await`, а `orderId` и `eventId` связывают покупку, сообщение и проекцию.

### 4. Сверить проекцию в режиме dry-run

`Reconciliation.asBlock` читает покупку как источник истины и сравнивает её с проекцией того же события. Для свежей
проекции покажите `MATCHED`. Снимки всей строки PostgreSQL до и после запроса должны совпасть, включая `revision`. Для
отсутствующей или устаревшей проекции пробный режим возвращает `DIFF_FOUND`. Этот случай удобнее показать на
интеграционном тесте с подготовленными
данными. [Конфигурация сверки](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/http/WorkflowRoutesConfiguration.kt) · [Тест dry-run](../shopping-app/src/integrationTest/kotlin/pers/yurvnick/reactive/blueprint/shop/integration/PurchaseIntegrationTest.kt).

```bash
projection_snapshot() {
  docker compose -f infra/compose.yaml exec -T postgres \
    psql -X -U shop -d shop -Atq -v ON_ERROR_STOP=1 -v event_id="$EVENT_ID" <<'SQL'
SELECT row_to_json(r) FROM shop_received_result r WHERE event_id = :'event_id';
SQL
}

BEFORE=$(projection_snapshot)
test -n "$BEFORE" &&
  curl -fsS "$BASE/shop/results/reconcile" \
    -H 'Content-Type: application/json' \
    --data "$(jq -nc --arg order "$ORDER" '{orderId:$order,dryRun:true}')" |
  jq -e 'select(.outcome == "MATCHED")'
AFTER=$(projection_snapshot)
test -n "$BEFORE" && test "$BEFORE" = "$AFTER" &&
  jq '{event_id,total_minor,revision}' <<<"$AFTER"
```

### Какие тесты открыть после демо

| Что разобрать                                                                   | Где смотреть                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
|---------------------------------------------------------------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Расчёт суммы, валидация оплаты и ветка ручной проверки                          | [Предметные правила покупки](../shopping-app/src/test/kotlin/pers/yurvnick/reactive/blueprint/shop/domain/PurchaseRulesTest.kt), [валидация оплаты](../shopping-app/src/test/kotlin/pers/yurvnick/reactive/blueprint/shop/application/checkout/CheckoutValidationTest.kt), [выбор ветки в цепочке](../shopping-app/src/test/kotlin/pers/yurvnick/reactive/blueprint/shop/application/PurchaseChainComponentTest.kt)                                                                  |
| Исполнение и вложенные блоки                                                    | [Сигналы Reactor](../blueprint-starter/src/test/kotlin/pers/yurvnick/reactive/blueprint/starter/ReactiveChainTest.kt), [развилки и контекст](../blueprint-starter/src/test/kotlin/pers/yurvnick/reactive/blueprint/starter/StepOperationsTest.kt), [композиция пакетной обработки, кэша и саги](../blueprint-starter/src/test/kotlin/pers/yurvnick/reactive/blueprint/starter/ProcessPatternBlockCompositionTest.kt)                                                                 |
| Порядок отправки и отметки в outbox                                             | В [тесте композиции](../blueprint-starter/src/test/kotlin/pers/yurvnick/reactive/blueprint/starter/PatternBlockCompositionTest.kt) `TestPublisher` раздельно выпускает сигнал брокера и завершение отметки. В [контрактах доставки](../blueprint-core/src/test/kotlin/delivery/pers/yurvnick/reactive/blueprint/core/DeliveryContractsTest.kt) тест `relay waits for broker confirmation before marking and emits ID after mark completes` проверяет тот же порядок на уровне relay. |
| Отмена чтения по дедлайну и передача результата задания на сверку               | [Бюджет опроса](../shopping-app/src/test/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/http/PurchaseTaskStatusServiceTest.kt), [композиция задания, опроса и сверки](../blueprint-starter/src/test/kotlin/pers/yurvnick/reactive/blueprint/starter/TaskPatternBlockCompositionTest.kt)                                                                                                                                                                                        |
| Классификация ошибок и ответ транспорта                                         | [Правила стартера](../blueprint-starter/src/test/kotlin/pers/yurvnick/reactive/blueprint/starter/InfrastructureErrorClassifiersTest.kt), [HTTP](../shopping-app/src/test/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/http/RestErrorsTest.kt), [Kafka](../shopping-app/src/test/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/kafka/KafkaErrorHandlerTest.kt)                                                                                                         |
| Порядок и подтверждение Kafka, сбои Redis и PostgreSQL, компенсация в Cassandra | [Интеграционные тесты на Docker](../shopping-app/src/integrationTest/kotlin/pers/yurvnick/reactive/blueprint/shop/integration/PurchaseIntegrationTest.kt). Например, тест конфликта `eventId` подтверждает откат покупки и inbox в PostgreSQL.                                                                                                                                                                                                                                       |

Команды общего прогона и отчёта собраны в разделе [Тесты и покрытие](../README.md#тесты-и-покрытие).

### Дополнительный показ повторной доставки Kafka

Консольный producer принимает JSON-текст. Сквозные тесты передают `PurchaseCommand`, читают `PurchaseResult` и
`DeadLetter` через настроенные сериализаторы. Запросы WebTestClient тоже собираются из DTO, а ответы читаются как типы.
Сгенерируйте новые ключи для каждого показа. Первая команда создаёт покупку, вторая отправляет ту же запись ещё раз.
Брокер принимает обе. Обработчик магазина распознаёт повтор по inbox.

```bash
BASE=http://127.0.0.1:8080
RUN="talk-$(date +%s)"
ORDER="${RUN}-kafka"
EVENT="${RUN}-message"
BODY=$(printf '{"orderId":"%s","sku":"book","quantity":2}' "$ORDER")

printf '%s|%s\n' "$EVENT" "$BODY" "$EVENT" "$BODY" |
  docker compose -f infra/compose.yaml exec -T kafka \
    /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server localhost:9092 --topic purchase.commands \
    --property parse.key=true --property 'key.separator=|'
```

Сначала прочитайте покупку, затем результат. Результат появляется после того, как relay отправит запись outbox в Kafka,
а потребитель `purchase.results` сохранит проекцию. Если пришёл `404`, повторите чтение через секунду. При успехе сумма
за две книги составит `3000` в минимальных денежных единицах.

```bash
curl -i "$BASE/shop/orders/$ORDER"
curl -i "$BASE/shop/results/purchase-completed-$ORDER"
curl -i "$BASE/shop/orders" \
  -H 'Content-Type: application/json' \
  -d '{"orderId":" ","sku":" ","quantity":0}'
```

Последний запрос возвращает `422` с тремя нарушениями и `X-Correlation-Id`. Откройте лог `validate-command` по этому
идентификатору. Факт фиксации смещения Kafka и отсутствие второй записи outbox проверяются в `PurchaseIntegrationTest`.
HTTP показывает бизнес-результат и состояние
проекции. [Сквозные сценарии](../shopping-app/src/integrationTest/kotlin/pers/yurvnick/reactive/blueprint/shop/integration/PurchaseIntegrationTest.kt).

</details>
