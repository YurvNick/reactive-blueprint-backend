# Паттерны магазина

| Если нужно                                                             | Что делает магазин                                                                                                                                       | Где подключено                                                                                                                                                                                                                                                           |
|------------------------------------------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Применить одинаковые правила покупки из REST, Kafka и фонового задания | Собирает цепочку с типизированным состоянием. При ручной проверке формирует ответ сразу, при подтверждении запускает ветку записи                        | [ShopConfiguration](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/config/ShopConfiguration.kt)                                                                                                                                                   |
| Прочитать карточку товара                                              | Cache-aside берёт карточку из Redis с TTL, а при промахе читает Cassandra                                                                                | [Каталог покупки](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/config/ShopConfiguration.kt)                                                                                                                                                     |
| Распознать повтор команды Kafka                                        | Inbox хранит ключ команды. Смещение фиксируется после обработки или подтверждения отправки отказа в DLQ                                                  | [PurchaseKafka](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/kafka/PurchaseKafka.kt)                                                                                                                                                    |
| Доставить событие о сохранённой покупке                                | Transactional outbox фиксирует покупку и событие атомарно. Relay выставляет `sent` после подтверждения Kafka, а при повторе использует прежний `eventId` | [R2dbcPurchaseStore](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/postgres/R2dbcPurchaseStore.kt) · [OutboxRelay](../blueprint-core/src/main/kotlin/delivery/pers/yurvnick/reactive/blueprint/core/TransactionalOutbox.kt)              |
| Принять длительную операцию и дождаться результата                     | Async tasks выдаёт ссылку после записи задания. Polling ждёт конечного состояния, по истечении срока маршрут читает свежий статус                        | [ShopRoutes](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/http/ShopRoutes.kt) · [PurchaseTaskStatusService](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/http/PurchaseTaskStatusService.kt)            |
| Импортировать независимые покупки                                      | Batch ограничивает параллелизм и возвращает частичные результаты в исходном порядке                                                                      | [WorkflowRoutesConfiguration](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/http/WorkflowRoutesConfiguration.kt)                                                                                                                         |
| Согласовать резерв Cassandra и оплату PostgreSQL                       | Сага выполняет компенсации при подтверждённом отказе. Неизвестный исход требует сверки                                                                   | [CheckoutConfiguration](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/config/CheckoutConfiguration.kt) · [Тест компенсации](../shopping-app/src/test/kotlin/pers/yurvnick/reactive/blueprint/shop/application/checkout/CheckoutComponentTest.kt) |
| Сверить проекцию с покупкой                                            | Reconciliation в режиме `dryRun` возвращает результат сравнения. Исправление проверяет ревизию найденной строки                                          | [R2dbcResultProjection](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/postgres/R2dbcResultProjection.kt)                                                                                                                                 |

## Сборка сервиса

`BlueprintPatterns.service` принимает блоки с общим DTO и отдельный блок ответа. Валидация, расчёт и выбор ветки
остаются функциями Kotlin. Чтение и запись вызывают реактивные порты. `StepExecutor` выполняет блоки при подписке и
передаёт потоковому порту запрос элементов и
отмену. [Операции цепочки](TALK.md#из-каких-операций-собирать-цепочки) · [FlowBlock](../blueprint-core/src/main/kotlin/execution/pers/yurvnick/reactive/blueprint/core/FlowBlock.kt).

`Step.readOptional` и `Step.writeOptional` допускают пустое завершение. `Step.writeEffect` ждёт завершения `Mono<Void>`.
Локальный `recover` может дополнить DTO после исчерпания повторов
операции. [Step](../blueprint-starter/src/main/kotlin/pers/yurvnick/reactive/blueprint/starter/Step.kt) · [Контракт повторов](../blueprint-core/src/test/kotlin/execution/pers/yurvnick/reactive/blueprint/core/PatternRetryContractTest.kt).

### Как паттерн становится одним блоком сервиса

`asBlock` даёт готовому сервису или паттерну тот же контракт, что у обычного блока. `mapInput` переводит вход внешней
цепочки в тип блока, а `inState` переносит результат в DTO. В списке шагов ту же связь задают `Step.use` и
`Step.useOptional`. При пустом завершении `Step.useOptional` передаёт `null` в функцию
обогащения. [Тест композиции Kafka и outbox](../blueprint-starter/src/test/kotlin/pers/yurvnick/reactive/blueprint/starter/PatternBlockCompositionTest.kt).

| Паттерн        | Как подключить                                                                                                           | Что получит следующий блок                                                  |
|----------------|--------------------------------------------------------------------------------------------------------------------------|-----------------------------------------------------------------------------|
| Saga           | `saga.asBlock(name)`                                                                                                     | Итоговое состояние или ошибка с результатом компенсации                     |
| Batch          | `batch.asBlock(name, concurrency, idFor, operation)` или `batch.asBlock<T>(name, concurrency)` для списка `Operation<T>` | Список `Outcome<T>` в порядке входа                                         |
| Cache-aside    | `cache.asBlock(name, key)` или `cache.asBlock(name)` для входа-ключа                                                     | Значение из кэша или источника, при отсутствии значения пустое завершение   |
| Async tasks    | `tasks.asBlock(name, command)` или `tasks.asBlock(name)` для прямой команды, `tasks.statusBlock(name)` для чтения        | Квитанция после регистрации или текущий статус                              |
| Polling        | `polling.asBlock(name, read, terminal)`, где `read` — порт или блок чтения                                               | Первое конечное состояние. Для блока чтения политика повтора задаётся в нём |
| Reconciliation | `reconcile.asBlock(name, key, dryRun)`                                                                                   | Результат сравнения или условного исправления                               |
| Workflow       | `workflow.asBlock(name)`                                                                                                 | Результат сценария с корутинами. Отмена доходит до текущего ожидания        |

Для вызова `asBlock(name)` у cache-aside и async tasks импортируйте `pers.yurvnick.reactive.blueprint.core.asBlock`.
Примеры вложения можно открыть в тестах
композиции. [Batch, кэш и сага](../blueprint-starter/src/test/kotlin/pers/yurvnick/reactive/blueprint/starter/ProcessPatternBlockCompositionTest.kt) · [Задание, опрос и сверка](../blueprint-starter/src/test/kotlin/pers/yurvnick/reactive/blueprint/starter/TaskPatternBlockCompositionTest.kt).

## Как увидеть ошибку

- REST возвращает `application/problem+json` с кодом, `correlationId`, доступными кадрами цепочки и нарушениями полей.
  Статус задания и результат саги используют тот же отчёт в поле
  `failure`. [RestErrorHandler](../blueprint-core/src/main/kotlin/web/pers/yurvnick/reactive/blueprint/core/RestErrorHandler.kt).
- Kafka отправляет предметный отказ в `purchase.dlq` с ключом события и отчётом. При временной ошибке обработчик
  повторяет запись, а смещение остаётся прежним. Так, сбой Redis даёт REST-ответ `503` с кодом
  `REDIS_TEMPORARILY_UNAVAILABLE` и запускает повтор
  Kafka. [KafkaErrorHandler](../shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/kafka/KafkaErrorHandler.kt) · [Интеграционные тесты](../shopping-app/src/integrationTest/kotlin/pers/yurvnick/reactive/blueprint/shop/integration/PurchaseIntegrationTest.kt).
- `Validator<T>` описывает отдельную проверку, а `Validation` собирает независимые нарушения. Для собственных исключений
  зарегистрируйте бин `ErrorClassifier` с кодом и категорией ошибки. Стартер проверяет такие бины перед встроенными
  классификаторами. [Контракт валидации](../blueprint-core/src/main/kotlin/validation/pers/yurvnick/reactive/blueprint/core/Validation.kt) · [Пример классификатора](TALK.md#как-подключить-собственное-правило-ошибок).

## Границы реализации

Relay рассчитан на один экземпляр приложения. Для нескольких реплик хранилище должно распределять захват записей. Журнал
оплаты защищает заказ от параллельного запуска саги, а при неизвестном результате сохраняет
`RECONCILIATION_REQUIRED`. [Разбор outbox](TALK.md#4-transactional-outbox-сохраняет-событие-вместе-с-покупкой) · [Разбор саги](TALK.md#5-сага-оплаты-и-компенсации).
