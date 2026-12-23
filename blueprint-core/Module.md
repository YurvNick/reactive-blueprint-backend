# Module blueprint-core

Исполнитель блоков и реактивные паттерны для Kotlin и Spring WebFlux. KDoc описывает назначение операций, их сигналы и обязанности адаптера.

# Package pers.yurvnick.reactive.blueprint.core

## Где лежат исходники

| Папка | Содержимое |
| --- | --- |
| `execution` | Исполняемые блоки, журнал, повторные попытки и отчёты об ошибках |
| `delivery` | Входящий журнал (inbox), подтверждение доставки, DLQ и outbox |
| `process` | Сага, пакетная обработка, кэш, сверка, опрос состояния и фоновые задания |
| `validation` | Контракт валидатора и сбор нарушений |
| `web` | Функциональные обработчики WebFlux и HTTP-ошибки |

## Как выбрать блок

- `FlowBlock.sync` подходит для проверки, расчёта или подготовки ответа обычной функцией Kotlin.
- `FlowBlock.read` и `FlowBlock.write` вызывают реактивный порт, который возвращает `Mono<T>`.
- `FlowBlock.effect` ждёт завершения `Mono<Void>` после записи или подтверждения брокера и возвращает прежнее состояние.
- `FlowBlock.stream` передаёт элементы `Flux` и учитывает запрос следующих элементов и отмену подписки.
- `StepExecutor.blocking` адаптирует вызов блокирующего SDK.

`StepExecutor.execute` запускает отдельный блок при подписке, а `StepExecutor.append` передаёт в блок результат предыдущей операции.

## Где проверить гарантии

| Тест | Что проверяет |
| --- | --- |
| `StepKindsContractTest`, `ExecutionContractTest`, `PatternRetryContractTest` | Сигналы, журнал, отмена, диагностика и повторы допустимых операций |
| `DeliveryContractsTest` | Inbox, DLQ и порядок шагов публикации outbox |
| `ProcessContractsTest` | Компенсации, кэш, задания, опрос и сверка |
| `PurchaseIntegrationTest` в `shopping-app` | Реальные транзакции, идемпотентность и фиксация смещений Kafka |
