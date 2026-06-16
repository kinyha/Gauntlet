# Gauntlet — техническая документация

Подробное описание реализации MVP: архитектура, модули, поток данных, устройство
матчинг-движка, модель конкурентности, конфигурация, запуск, тестирование и проектные
решения. Высокоуровневый замысел — в [`gauntlet-spec.md`](../gauntlet-spec.md), краткая
инструкция запуска — в [`README.md`](../README.md).

---

## 1. Что это и зачем

Gauntlet — полигон («арена»), где несколько торговых ботов-стратегий торгуют на общей
бирже одним инструментом. В центре — собственный **матчинг-движок** (order book +
сведение встречных заявок). Сервисы общаются через **Kafka**, снаружи — веб-дашборд
со стаканом, лентой сделок и лидербордом.

Проект учебный: его задача — вытащить на поверхность **многопоточность** и **Kafka**
(распределённость, гарантии порядка, consumer groups, идемпотентность, offset-менеджмент)
в реалистичном финтех-контексте.

Ключевые решения:
- Kafka настоящая с первого дня → сервисы действительно распределённые.
- Матчинг-движок — **single-writer per instrument**: порядок гарантируется партицией
  Kafka, стакан мутирует ровно один поток → блокировки на стакане не нужны.
- MVP сознательно ограничен одним инструментом (`GLT`) и базовыми типами ордеров.

---

## 2. Архитектура

```
                         market-data (fan-out)
   ┌──────────────┐   ┌────────────────────────┐   ┌──────────────────┐
   │ Market Feed  │──▶│         Боты x3         │──▶│  Matching Engine │
   │ (random walk)│   │ momentum / mean-rev /   │   │   (order book,   │
   └──────────────┘   │ random — каждый в своей │   │ price-time match)│
                      │     consumer group      │   └────────┬─────────┘
                      └────────────────────────┘   orders   │
                                                   (key=     │ executions
                                                    instr.)  │ book-updates
                                                             ▼
                                                   ┌──────────────────┐
                                                   │    Dashboard     │
                                                   │ Thymeleaf + SSE, │──▶ браузер
                                                   │ лидерборд, P&L   │
                                                   └────────┬─────────┘
                                                            │ JDBC (idempotent upsert)
                                                            ▼
                                                       ┌─────────┐
                                                       │ Postgres│
                                                       └─────────┘
```

### Сервисы и порты

| Модуль | Тип | Порт | Роль |
|---|---|---|---|
| `common` | библиотека | — | DTO событий + константы топиков, общий код для всех |
| `market-feed` | Spring Boot | — | генерит синтетические котировки (random walk) → `market-data` |
| `bots` | Spring Boot | 8082 | 3 стратегии, каждая в своей consumer group, шлют ордера → `orders` |
| `matching-engine` | Spring Boot | 8081 | order book + матчинг, публикует `executions` и `book-updates`; `/actuator/book` |
| `dashboard` | Spring Boot | 8080 | SSE-арена + журнал сделок в Postgres |

### Топики Kafka

| Топик | Производитель → Потребитель | Партиции (MVP) | Ключ | Назначение |
|---|---|---|---|---|
| `market-data` | Market Feed → боты | 1 | instrument | котировки, fan-out на всех ботов |
| `orders` | боты → движок | 1 | **instrument** | заявки; ключ = инструмент → строгий порядок |
| `executions` | движок → дашборд/БД | 1 | instrument | состоявшиеся сделки |
| `book-updates` | движок → дашборд | 1 | instrument | снапшоты стакана (топ-N уровней) |

**Почему ключ = инструмент.** Все заявки одного инструмента попадают в одну партицию.
Kafka гарантирует порядок внутри партиции → единственный поток движка читает их строго
последовательно → стакан мутирует один поток без гонок. Это фундамент модели
конкурентности (раздел 6).

---

## 3. Модель событий (`common`)

Все события — Java `record` в пакете `com.gauntlet.common.events`, сериализуются в JSON
(Spring Kafka `JsonSerializer`/`JsonDeserializer`). Денежные величины — `BigDecimal`.

```java
record Quote(String instrument, BigDecimal price, long ts)

enum Side { BUY, SELL }
enum OrderType { LIMIT, MARKET }

record Order(String orderId, String botId, String instrument,
             Side side, OrderType type, BigDecimal price, long qty, long ts)

record Execution(String execId, String instrument, BigDecimal price, long qty,
                 String buyOrderId, String sellOrderId,
                 String buyBotId, String sellBotId, long ts)

record BookLevel(BigDecimal price, long qty)
record BookSnapshot(String instrument, List<BookLevel> bids, List<BookLevel> asks,
                    long version, long ts)
```

Константы топиков и инструмента — в `com.gauntlet.common.Topics`.

> **Важная деталь сборки.** В корневом `build.gradle` ко всем модулям применяется флаг
> компилятора `-parameters`. Без него Jackson не может сопоставить компоненты record'а
> с полями JSON по имени при десериализации.

---

## 4. Поток данных end-to-end

1. **Market Feed** по таймеру (`@Scheduled`, интервал из конфига) генерит `Quote`
   методом random walk (шаг ± волатильность, мягкий возврат к базовой цене) и шлёт в
   `market-data` с ключом = инструмент.
2. **Боты** — каждый в своей consumer group — получают **каждый** тик (fan-out). По
   своей стратегии бот может сформировать `Order` и отправить в `orders`.
3. **Matching Engine** одним потоком читает `orders` по порядку, прогоняет каждый ордер
   через `OrderBook.match()`, публикует получившиеся `Execution` в `executions` и
   свежий `BookSnapshot` в `book-updates`.
4. **Dashboard** слушает `executions` и `book-updates`: пишет сделки в Postgres,
   обновляет in-memory состояние (стакан, лента, P&L по ботам) и пушит всё в браузер
   через SSE.

---

## 5. Матчинг-движок — ядро

Код: `matching-engine/src/main/java/com/gauntlet/matching/`.

### 5.1 Структуры order book (`domain/OrderBook.java`)

- Две стороны, обе — `TreeMap<BigDecimal, Deque<RestingOrder>>` (цена → FIFO-очередь):
  - **bids** (покупка): `TreeMap` с `Collections.reverseOrder()` → лучшая (самая высокая)
    цена = `firstKey()`.
  - **asks** (продажа): `TreeMap` с натуральным порядком → лучшая (самая низкая) цена =
    `firstKey()`.
- Внутри ценового уровня — `ArrayDeque<RestingOrder>` (**FIFO = time priority**: кто
  раньше пришёл, тот раньше исполнится).
- `RestingOrder` (`domain/RestingOrder.java`) — мутабельный остаток заявки в стакане
  (`orderId, botId, side, price, remainingQty`). Мутабельность безопасна: к нему
  прикасается только поток-матчер.

### 5.2 Алгоритм матчинга (price-time priority)

`OrderBook.match(Order incoming) → List<Execution>`:

```
remaining = incoming.qty
opposite  = (incoming BUY) ? asks : bids
пока remaining > 0 и opposite не пуст:
    best = лучший ценовой уровень opposite (firstEntry)
    если не пересекается с best.price → стоп
    пока remaining > 0 и очередь уровня не пуста:
        resting = голова очереди
        traded  = min(remaining, resting.remainingQty)
        → Execution по цене resting.price на traded
        remaining     -= traded
        resting.reduce(traded)
        если resting исчерпан → убрать из очереди
    если уровень опустел → удалить ценовой уровень
# хвост входящего ордера:
если remaining > 0 и type == LIMIT → положить остаток в стакан (свою сторону)
# остаток MARKET-ордера просто отбрасывается
version++
```

Условие пересечения (`crosses`):
- MARKET — всегда пересекается (берёт по любой доступной цене);
- LIMIT BUY — `incoming.price ≥ best ask`;
- LIMIT SELL — `incoming.price ≤ best bid`.

**Цена сделки = цена заявки, стоявшей в стакане** (price improvement достаётся
агрессору). Сторонам сделки корректно проставляются buy/sell orderId и botId.

### 5.3 Примеры (с пустого стакана)

1. `SELL 10 @ 101` → сделок нет, ложится в asks. Затем `BUY 10 @ 102` → 1 сделка
   **10 @ 101**, стакан пуст.
2. `SELL 4 @ 100`, затем `BUY 10 @ 100` → сделка 4 @ 100, остаток **6** ложится в bids.
3. `SELL 5 @ 100` (A), `SELL 5 @ 100` (B), затем `BUY 6 @ 100` → 5 от A, затем 1 от B
   (FIFO внутри уровня).
4. `MARKET BUY 10` при `SELL 3 @ 100` → сделка 3 @ 100, остаток 7 **отменяется**.

Эти сценарии закреплены юнит-тестами (`OrderBookTest`).

### 5.4 Снапшот стакана

`OrderBook.snapshot(depth)` строит **immutable** `BookSnapshot` из топ-`depth` уровней
каждой стороны (по умолчанию 10), суммируя объём на уровне. `version` монотонно растёт —
по нему читатель отличает свежесть.

---

## 6. Модель конкурентности (главная тема)

### 6.1 Single-writer per instrument

`engine/MatchingService.java` — `@KafkaListener(topics = ORDERS, concurrency = "1")`.
Поскольку `orders` имеет одну партицию на инструмент и контейнер запущен с
`concurrency = 1`, **ровно один поток** владеет `OrderBook` и мутирует его. Локов на
стакане нет вообще. Порядок обработки = порядок в партиции Kafka. Это паттерн
actor / single-writer в духе LMAX Disruptor: и корректнее, и быстрее наивных блокировок.

### 6.2 Конкурентное чтение (copy-on-write)

Дашборду и `/actuator/book` нужен снапшот стакана, пока матчер его мутирует. Решение:
после обработки каждого ордера матчер строит **новый immutable** `BookSnapshot` и
кладёт его в `volatile BookSnapshot latest`. Читатель (HTTP-поток Tomcat в
`engine/BookEndpoint.java`) читает `latest` и **никогда не видит рваное состояние** —
он получает либо старый, либо новый снапшот целиком. Это настоящая read/write задача,
решённая через copy-on-write + `volatile`-публикацию, а не через блокировку.

### 6.3 Идемпотентность ордеров

В `MatchingService` — ограниченный по размеру `LinkedHashMap` (access-order, лимит
100 000) обработанных `orderId`. Повторно доставленный ордер (at-least-once Kafka)
игнорируется и не порождает двойных сделок.

### 6.4 Конкурентность на других участках

- **Боты** — несколько конкурентных продьюсеров в `orders`.
- **Dashboard** — состояние обновляется из потоков Kafka-листенеров (`executions` и
  `book-updates` — разные потоки), читается из HTTP/SSE-потоков. Защита: `volatile`
  для книги (copy-on-write) и `synchronized` для P&L/ленты (`model/MarketState.java`).

---

## 7. Боты и стратегии

Код: `bots/src/main/java/com/gauntlet/bots/`.

- `strategy/Strategy` — интерфейс `Optional<Order> onQuote(Quote)`.
- `strategy/AbstractStrategy` — общий код, helper `limit(side, price)` строит LIMIT-ордер
  с `UUID` orderId и фиксированным `qty`. `MARKETABLE_OFFSET = 0.50` — на сколько ордер
  «проезжает» через мид, чтобы гарантированно пересечься.
- Стратегии:
  - **`MomentumStrategy`** — цена выросла → агрессивный BUY (по `price + offset`), упала →
    агрессивный SELL. Забирает ликвидность → порождает сделки.
  - **`MeanReversionStrategy`** — держит скользящее среднее (окно 20); цена сильно выше
    среднего (на `band = 0.75`) → SELL, сильно ниже → BUY. Тоже маркетабельные ордера.
  - **`RandomStrategy`** — рыночный мейкер: с вероятностью ~60% ставит **пассивный**
    лимит на случайной стороне, отступив от мида. Именно он наполняет стакан
    ликвидностью, в которую «бьют» momentum/mean-reversion.

`BotListeners.java` — три `@KafkaListener` на `market-data` с **разными** `groupId`
(`bot-momentum`, `bot-mean-reversion`, `bot-random`) → fan-out: каждый бот видит все
котировки. Полученный ордер публикуется в `orders` с ключом = инструмент.

---

## 8. Dashboard

Код: `dashboard/src/main/java/com/gauntlet/dashboard/`.

- `kafka/DashboardListeners.java` — два `@KafkaListener`:
  - `executions` → сохранить в Postgres, обновить `MarketState`, разослать в браузеры
    события `trade` и `leaderboard`, затем **вручную** закоммитить offset.
  - `book-updates` → обновить книгу в `MarketState`, разослать событие `book`, закоммитить.
- `model/MarketState.java` — in-memory витрина: `volatile BookSnapshot`, лента последних
  50 сделок, и P&L по ботам.
  - **Лидерборд (mark-to-market P&L)**: на каждую сделку покупатель тратит кэш и набирает
    позицию (`cash -= price*qty`, `position += qty`), продавец наоборот. P&L бота =
    `cash + position * lastPrice` (последняя цена сделки). Сортировка по P&L убыванию.
- `web/SseEmitters.java` — реестр активных SSE-подключений (`CopyOnWriteArrayList`),
  методы `broadcast` (всем) и `sendTo` (одному — для начального состояния новой вкладки).
- `web/DashboardController.java` — `GET /` (страница Thymeleaf) и
  `GET /stream` (`text/event-stream`): регистрирует emitter и сразу досылает текущие
  `book`, `leaderboard`, `trades`.
- `resources/templates/index.html` — тёмная страница на трёх панелях (стакан / лента /
  лидерборд); чистый JS слушает `EventSource('/stream')` и перерисовывает таблицы.

---

## 9. Персистентность и надёжность

- **Схема** (`resources/db/migration/V1__executions.sql`, применяется Flyway на старте):
  таблица `executions` с `exec_id` в PK и индексами по `(instrument, ts)`, `buy_bot_id`,
  `sell_bot_id`.
- **Идемпотентность записи** (`persistence/ExecutionRepository.java`):
  `INSERT ... ON CONFLICT (exec_id) DO NOTHING`. Повторная доставка сделки не плодит
  дублей.
- **Offset-менеджмент**: дашборд работает в режиме `ack-mode: manual` и
  `enable-auto-commit: false`. Offset коммитится **только после** успешной обработки
  (запись + рассылка). Это at-least-once; в паре с идемпотентным upsert получается
  безопасно при сбоях/перебалансировке.

---

## 10. Конфигурация

Адреса инфраструктуры переопределяются переменными окружения (значения по умолчанию —
для локального запуска):

| Переменная | Default | Где используется |
|---|---|---|
| `KAFKA_BOOTSTRAP` | `localhost:9092` | все сервисы |
| `DB_URL` | `jdbc:postgresql://localhost:5433/gauntlet` | dashboard |
| `DB_USER` / `DB_PASSWORD` | `gauntlet` / `gauntlet` | dashboard |

Прикладные параметры (в `application.yml` соответствующих модулей):

- `gauntlet.feed.*` — `instrument`, `base-price`, `volatility`, `interval-ms`.
- `gauntlet.bots.*` — `instrument`, `qty`, `mean-reversion.window`, `mean-reversion.band`.
- `gauntlet.matching.*` — `instrument`, `snapshot-depth`.

### Сериализация JSON через Kafka — нюансы

- **Producers** (`JsonSerializer`) включают `enable.idempotence=true`, `acks=all`.
- **matching-engine** consumer читает только `Order`: `use.type.headers: false` +
  `spring.json.value.default.type: ...events.Order` (игнорирует заголовок типа).
- **bots** consumer читает только `Quote`: аналогично с `default.type: ...events.Quote`.
- **dashboard** consumer читает **два** типа (`Execution`, `BookSnapshot`) с двух топиков
  → полагается на **заголовки типа** (producer движка их проставляет по умолчанию) +
  `spring.json.trusted.packages: com.gauntlet.common.events`.
- `market-feed`/`bots` используют голый `spring-boot-starter`, в котором нет
  `jackson-databind` → он добавлен явно (нужен `JsonSerializer`).

---

## 11. Сборка и запуск

Требуется: **JDK 21**, запущенный **Docker Desktop**.

```powershell
# 1. Инфраструктура (Kafka KRaft + Postgres)
docker compose up -d

# 2. Сервисы (по jar; каждый в своём окне) либо ./gradlew :<module>:bootRun
./gradlew bootJar
java -jar matching-engine/build/libs/*.jar
java -jar market-feed/build/libs/*.jar
java -jar bots/build/libs/*.jar
java -jar dashboard/build/libs/*.jar

# 3. Арена
start http://localhost:8080
```

- Живой стакан движка: `http://localhost:8081/actuator/book`.
- Контейнерный Postgres слушает хостовый порт **5433** (чтобы не конфликтовать с
  локальным Postgres на 5432).

> Gradle wrapper уже сгенерирован (Gradle 8.14). Если в системе нет интернета для
> скачивания дистрибутива — он подтянется из кэша `~/.gradle/wrapper/dists`.

---

## 12. Тестирование

```powershell
./gradlew :matching-engine:test --tests "*OrderBookTest"   # юнит, без Docker
./gradlew test                                             # + Testcontainers (нужен Docker)
```

- **`OrderBookTest`** — 6 юнит-тестов на алгоритм матчинга (пересечение, частичное
  исполнение, FIFO в уровне, приоритет лучшей цены, отмена остатка MARKET).
- **`MatchingEngineIntegrationTest`** — поднимает реальную Kafka через Testcontainers,
  публикует два встречных ордера и проверяет, что `Execution` появляется на топике.

> **Известная проблема окружения.** На очень свежих сборках Docker Desktop (движок 29.x)
> вшитый в Testcontainers `docker-java` не договаривается по API через named pipe
> (`/info` → HTTP 400). CLI и `docker compose` при этом работают. Обход: включить в
> Docker Desktop *Expose daemon on tcp://localhost:2375 without TLS* и задать
> `DOCKER_HOST=tcp://localhost:2375`. Сквозную проверку в этом проекте делали через
> `docker compose` + запуск сервисов (это покрывает больше, чем сам тест).

### Результат живой проверки

Поднята инфраструктура, запущены все 4 сервиса; за прогон **в Postgres записано 110
сделок** между всеми тремя ботами, `book-updates` отдаёт корректный стакан, дашборд
на 8080 отдаёт страницу и SSE-поток, `/actuator/book` — живой снапшот.

---

## 13. Структура проекта

```
gauntlet-service/
├─ build.gradle / settings.gradle / gradle.properties   # multi-module, Java 21, BOM
├─ docker-compose.yml                                    # Kafka (KRaft) + Postgres
├─ README.md / ARCHITECTURE.md / gauntlet-spec.md
├─ common/
│  └─ src/main/java/com/gauntlet/common/
│     ├─ Topics.java
│     └─ events/ {Quote, Order, Execution, BookLevel, BookSnapshot, Side, OrderType}
├─ market-feed/
│  └─ src/main/java/com/gauntlet/marketfeed/ {MarketFeedApplication, FeedProperties, QuoteGenerator}
├─ bots/
│  └─ src/main/java/com/gauntlet/bots/
│     ├─ BotsApplication, BotListeners
│     └─ strategy/ {Strategy, AbstractStrategy, Momentum, MeanReversion, Random}
├─ matching-engine/
│  ├─ src/main/java/com/gauntlet/matching/
│  │  ├─ MatchingEngineApplication
│  │  ├─ domain/ {OrderBook, RestingOrder}
│  │  └─ engine/ {MatchingService, BookEndpoint}
│  └─ src/test/java/.../ {OrderBookTest, MatchingEngineIntegrationTest}
└─ dashboard/
   └─ src/main/
      ├─ java/com/gauntlet/dashboard/
      │  ├─ DashboardApplication
      │  ├─ kafka/DashboardListeners
      │  ├─ model/ {MarketState, BotStat}
      │  ├─ persistence/ExecutionRepository
      │  └─ web/ {DashboardController, SseEmitters}
      └─ resources/ {application.yml, templates/index.html, db/migration/V1__executions.sql}
```

---

## 14. Технологические решения и обоснования

| Слой | Выбор | Почему |
|---|---|---|
| Язык | Java 21 | целевой стек; records для DTO, virtual threads под эксперименты |
| Фреймворк | Spring Boot 3.4 + Spring Kafka | быстрый старт распределённых сервисов |
| Брокер | Kafka (KRaft, без Zookeeper) | ядро event-driven; гарантия порядка в партиции |
| БД | Postgres + Flyway | журнал сделок, миграции, идемпотентный upsert |
| Фронт | Thymeleaf + SSE | минимум возни, live-обновление без отдельного SPA |
| Тесты | JUnit 5 + Testcontainers | юнит на ядро + интеграция с реальной Kafka |
| Инфра | docker-compose | «поднял одной командой» |
| Сборка | Gradle multi-module | независимые сервисные модули + общий `common` |

---

## 15. Известные ограничения (MVP)

- Один инструмент `GLT`, по 1 партиции на топик. Шардинг по символам — в дорожной карте.
- Сериализация JSON (просто и наглядно). Avro/Schema Registry — за границей MVP.
- Типы ордеров — только LIMIT и MARKET (без stop/iceberg/IOC/FOK).
- P&L — упрощённый mark-to-market по последней цене сделки, без комиссий/проскальзывания.
- Testcontainers-тесты требуют Docker, с которым договаривается `docker-java` (см. §12).

---

## 16. Дорожная карта расширения

- **Реальные данные**: replay истории (Binance CSV) как фон + боты добавляют ликвидность.
- **Матчинг**: сравнение single-writer с lock-free/Disruptor; шардинг на много инструментов.
- **Типы ордеров**: stop, iceberg, IOC/FOK.
- **Боты**: параметры через UI, затем рантайм-DSL стратегий.
- **Риск-модуль**: позиции, маржа, лимиты, ликвидация.
- **Надёжность**: at-least-once + идемпотентность → exactly-once.
- **Хаос**: ручные события (обвал/halt) → авто chaos-харнесс.
- **Observability**: метрики Micrometer → трейсинг + Grafana.

---

## 17. Тезисы под собеседование

- **«Убрал локи переходом на single-writer per partition»** — порядок гарантирует
  партиция Kafka, стакан мутирует один поток; блокировки на стакане не нужны (§6.1).
- **Конкурентное чтение без блокировок** — copy-on-write immutable снапшот в
  `volatile`-ссылке: читатель никогда не видит рваное состояние (§6.2).
- **Гарантии Kafka** — ключ=инструмент → ordering; consumer groups → fan-out котировок
  всем ботам; at-least-once + идемпотентный upsert (`ON CONFLICT`) + ручной коммит
  offset → корректность при перебалансировке (§3, §7, §9).
- **System design** — разнесение на сервисы через брокер, явные контракты событий в
  `common`, чёткая граница «единое ядро на инструмент vs масштабируемые периферийные
  сервисы».
