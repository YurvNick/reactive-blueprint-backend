# Reactive Blueprint · магазин

Реактивный магазин на Kotlin и Spring Boot. Проект показывает, как собирать прикладные сценарии из блоков с общими
правилами выполнения, доставки и обработки ошибок.

## Куда смотреть

1. **Сквозное демо.** Один тест проводит асинхронный заказ от HTTP-запроса через Kafka до проекции в PostgreSQL и
   пробной сверки. [Команда запуска](docs/TALK.md#запустить-всё-демо-одним-тестом).
2. **Цепочка покупки.** В `purchaseService` собраны валидация, чтение каталога и выбор ветки записи.
   `PurchaseRules.decide` рассчитывает сумму и определяет, нужна ли ручная
   проверка. [Конфигурация](shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/config/ShopConfiguration.kt#L63) · [Правило покупки](shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/domain/Purchase.kt#L19).
3. **Библиотека.** Стартер регистрирует фабрики, `StepExecutor` выполняет шаги, а `asBlock` позволяет вставить паттерн в
   цепочку
   приложения. [Автоконфигурация](blueprint-starter/src/main/kotlin/pers/yurvnick/reactive/blueprint/starter/BlueprintAutoConfiguration.kt) · [Исполнитель](blueprint-core/src/main/kotlin/execution/pers/yurvnick/reactive/blueprint/core/StepExecutor.kt) · [Композиция](docs/patterns.md#как-паттерн-становится-одним-блоком-сервиса).
4. **Доставка при сбоях.** В Kafka-обработчике виден момент подтверждения, а в relay — порядок публикации и
   отметки. [Kafka-обработчик](shopping-app/src/main/kotlin/pers/yurvnick/reactive/blueprint/shop/adapter/kafka/PurchaseKafka.kt#L148) · [Outbox relay](blueprint-core/src/main/kotlin/delivery/pers/yurvnick/reactive/blueprint/core/TransactionalOutbox.kt#L148) · [Недоступность Kafka](docs/TALK.md#показать-что-происходит-при-сбое-kafka) · [Сбой отметки outbox](docs/TALK.md#показать-повторную-доставку-при-сбое-отметки-outbox).
5. **Тесты.** Сравните проверку бизнес-правил, сборки цепочки, контракта библиотеки и работы с реальными
   сервисами. [Предметные правила](shopping-app/src/test/kotlin/pers/yurvnick/reactive/blueprint/shop/domain/PurchaseRulesTest.kt) · [Сборка цепочки](shopping-app/src/test/kotlin/pers/yurvnick/reactive/blueprint/shop/application/PurchaseChainComponentTest.kt) · [Контракты доставки](blueprint-core/src/test/kotlin/delivery/pers/yurvnick/reactive/blueprint/core/DeliveryContractsTest.kt) · [Сквозные тесты](shopping-app/src/integrationTest/kotlin/pers/yurvnick/reactive/blueprint/shop/integration/PurchaseIntegrationTest.kt).

## Модули

- [`blueprint-core`](blueprint-core) реализует блоки, исполнитель и прикладные паттерны.
- [`blueprint-starter`](blueprint-starter) предоставляет автоконфигурацию, фабрики и DSL шагов.
- [`shopping-app`](shopping-app) собирает сценарии магазина из этих блоков и подключает HTTP, Kafka, PostgreSQL,
  Cassandra и Redis.

[Подробный разбор с демо](docs/TALK.md) · [Паттерны и ошибки](docs/patterns.md)

## Запуск

Нужны JDK 21, Docker и Docker Compose. Выполните команды из корня проекта.

```bash
docker compose -f infra/compose.yaml up -d --wait postgres cassandra kafka redis
docker compose -f infra/compose.yaml run --rm cassandra-init
./gradlew :shopping-app:bootRun
```

Магазин доступен на
`http://127.0.0.1:8080`. [Готовые HTTP-запросы](examples/http/shop.http) · [Параметры подключения и их значения по умолчанию](shopping-app/src/main/resources/application.yml)

Для запроса оплаты сначала создайте покупку и пополните кошелёк `wallet-42`. Выполните команду после запуска приложения,
когда схема PostgreSQL создана.

```bash
docker compose -f infra/compose.yaml exec -T postgres psql -U shop -d shop \
  -c "INSERT INTO shop_wallet(wallet_id, available_minor) VALUES ('wallet-42', 100000) ON CONFLICT DO NOTHING"
```

## Тесты и покрытие

```bash
./gradlew test
./gradlew :shopping-app:integrationTest
./gradlew check
```

Для `integrationTest` и `check` нужен Docker. `check` объединяет покрытие всех модулей и проверяет порог в **80% строк
**. Отчёт находится в `build/reports/coverage/index.html`. Покрытие тестов без контейнеров можно собрать командой
`./gradlew coverageReport -PunitCoverageOnly`.

## Подключение стартера

Опубликуйте библиотечные модули в локальный Maven-каталог.

```bash
./gradlew :blueprint-core:publishLibraryPublicationToBlueprintLocalRepository \
  :blueprint-starter:publishLibraryPublicationToBlueprintLocalRepository
```

Подключите в своём сервисе Maven-репозиторий `build/starter-repository` из Reactive Blueprint и зависимость
`implementation 'blueprint:blueprint-starter:0.1.0'`. Стартер зарегистрирует бин `BlueprintPatterns` для сборки
сценариев из шагов приложения.

Справочники API собираются командой
`./gradlew :blueprint-core:dokkaGeneratePublicationHtml :blueprint-starter:dokkaGeneratePublicationHtml` по пути
`build/dokka/html/index.html` в каждом библиотечном модуле.
