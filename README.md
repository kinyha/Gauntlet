# Gauntlet

Полигон, где торговые боты-стратегии торгуют на общей бирже через матчинг-движок.
Снаружи — наблюдаемая «арена» (стакан, лента сделок, лидерборд), внутри —
распределённая event-driven система на Kafka. Подробный спек: [`gauntlet-spec.md`](gauntlet-spec.md).

## Архитектура

```
[Market Feed] --market-data--> [Боты xN] --orders--> [Matching Engine] --executions--> [Dashboard]
                                   ^                          |
                                   +-------- book-updates ----+
```

| Модуль | Порт | Роль |
|---|---|---|
| `common` | — | DTO событий (`Quote/Order/Execution/BookSnapshot`) + константы топиков |
| `market-feed` | — | генерит синтетические котировки (random walk) → `market-data` |
| `bots` | 8082 | 3 стратегии (momentum / mean-reversion / random), каждая в своей consumer group |
| `matching-engine` | 8081 | order book + price-time матчинг, single-writer per instrument |
| `dashboard` | 8080 | Thymeleaf + SSE: стакан, лента, лидерборд; журнал сделок в Postgres |

Топики Kafka: `market-data`, `orders` (ключ = инструмент → строгий порядок),
`executions`, `book-updates`.

## Правило матчинга (price-time priority)

Входящий ордер сводится со встречной стороной, пока пересекается по цене и есть объём;
сделка проходит по цене **стоявшей в стакане** заявки; внутри ценового уровня — FIFO.

Примеры (один инструмент, начинаем с пустого стакана):
1. `SELL 10 @ 101` — сделок нет, ложится в asks. Затем `BUY 10 @ 102` → 1 сделка
   **10 @ 101** (цена стоявшего продавца), стакан пуст.
2. `SELL 4 @ 100`, затем `BUY 10 @ 100` → сделка 4 @ 100, остаток **6** ложится в bids.
3. `SELL 5 @ 100` (bot A), `SELL 5 @ 100` (bot B), затем `BUY 6 @ 100` → 5 от A
   (пришёл раньше), потом 1 от B (FIFO).
4. `MARKET BUY 10` при `SELL 3 @ 100` → сделка 3 @ 100, остаток 7 **отменяется**
   (MARKET не ложится в стакан).

## Запуск (локально)

Нужны: JDK 21, Docker Desktop (запущенный).

```powershell
# 1. Поднять инфраструктуру (Kafka KRaft + Postgres)
docker-compose up -d

# 2. Запустить сервисы (каждый в своём терминале)
./gradlew :matching-engine:bootRun
./gradlew :market-feed:bootRun
./gradlew :bots:bootRun
./gradlew :dashboard:bootRun

# 3. Открыть арену
start http://localhost:8080
```

Живой стакан движка: `http://localhost:8081/actuator/book`.
Инспекция Kafka (топики, сообщения, consumer groups): `http://localhost:8090` (kafka-ui).

### Модель конкурентности матчера (переключаемая)

Движок умеет работать в двух режимах (`MATCHING_STRATEGY`, по умолчанию `single-writer`):

| Режим | Что делает | Зачем |
|---|---|---|
| `single-writer` | стакан мутируется без локов | прод-вариант: порядок гарантирует партиция Kafka + `concurrency=1` |
| `locked` | каждая операция под `ReentrantLock` | наивный baseline; время ожидания лока пишется в метрику `matching.lock.wait` |

```powershell
$env:MATCHING_STRATEGY="locked"; ./gradlew :matching-engine:bootRun
# метрики: http://localhost:8081/actuator/metrics/matching.match
#          http://localhost:8081/actuator/metrics/matching.lock.wait
```

Это «учебный приём» под собес: показать contention на `locked`, затем убрать локи
переходом на single-writer per partition и сравнить latency (`matching.match`).

### Конфиг ботов в Postgres

Параметры стратегий лежат в таблице `bot_config` (`bot_id`, `strategy`, `qty`,
`params jsonb`, `enabled`) — миграция `V2` (владелец схемы — `dashboard`). Сервис `bots`
читает её при старте (read-only) и строит стратегии из неё; если БД недоступна — откат
на дефолты из `application.yml`. Поменять, например, окно SMA можно прямо в БД:

```sql
UPDATE bot_config SET params = '{"window":"30","band":"1.0"}' WHERE bot_id='mean-reversion';
```

## Тесты

```powershell
./gradlew :matching-engine:test --tests "*OrderBookTest"   # юнит, без Docker
./gradlew test                                              # + Testcontainers (нужен Docker)
```

Интеграционные тесты (`*IntegrationTest`) поднимают реальную Kafka/Postgres через
Testcontainers — требуется запущенный Docker.

> **Известная проблема окружения.** На очень свежих сборках Docker Desktop (движок 29.x)
> вшитый в Testcontainers 1.20.x клиент `docker-java` не может договориться по API с
> демоном через named pipe (`/info` отдаёт HTTP 400). При этом `docker compose` и CLI
> работают, поэтому сквозная проверка делается через `docker-compose up` + запуск
> сервисов (см. ниже). Обход для Testcontainers: включить в Docker Desktop
> *Expose daemon on tcp://localhost:2375 without TLS* и задать `DOCKER_HOST=tcp://localhost:2375`.

Контейнерный Postgres вынесен на хостовый порт **5433** (в `docker-compose.yml`), чтобы
не конфликтовать с локально установленным Postgres на 5432.

## Конфигурация

Адреса инфраструктуры переопределяются переменными окружения:
`KAFKA_BOOTSTRAP` (по умолчанию `localhost:9092`), `DB_URL` / `DB_USER` / `DB_PASSWORD`.
Параметры фида и ботов — в их `application.yml` (`gauntlet.feed.*`, `gauntlet.bots.*`).
