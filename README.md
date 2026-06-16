# Gauntlet

Полигон, где торговые боты-стратегии торгуют на общей бирже через матчинг-движок.
Снаружи — наблюдаемая «арена» (стакан, лента сделок, лидерборд), внутри —
распределённая event-driven система на Kafka. Подробный спек: [`gauntlet-spec.md`](gauntlet-spec.md).

> **Статус:** работающий вертикальный срез — сквозной поток данных, матчинг и живая
> арена. Что ещё в работе — см. [«Статус и дальше»](#статус-и-дальше).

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
| `bots` | 8082 | стратегии momentum / random, каждая в своей consumer group |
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

## Модель конкурентности матчера

Стакан мутируется **без локов**: ровно один поток касается книги инструмента, что
гарантируют партиция Kafka (один инструмент → одна партиция → строгий порядок) и
listener с `concurrency=1`. Последний снапшот публикуется через `volatile`-ссылку
(copy-on-write), поэтому другие потоки читают консистентную книгу без рваного состояния.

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

Параметры стратегий и фида — в `application.yml` сервисов (`gauntlet.bots.*`,
`gauntlet.feed.*`). Postgres используется для журнала сделок (`executions`); боты
конфигурируются из yml.

## Тесты

```powershell
./gradlew :matching-engine:test   # юнит-тесты order book (price-time, FIFO, MARKET), без Docker
```

## Статус и дальше

**Готово (этот срез):** сквозной поток `market-feed → bots → matching-engine → dashboard`
через Kafka; price-time матчинг с покрытием юнит-тестами; single-writer движок; живая
арена (стакан, лента, лидерборд по SSE); журнал сделок в Postgres (идемпотентная вставка
по `exec_id`).

**В работе (роадмап):**
- **Бенчмарк конкурентности:** наивный `locked` (ReentrantLock) рядом с single-writer +
  Micrometer-метрики (`matching.match`, `matching.lock.wait`) → показать цену contention.
- **Больше стратегий + тюнинг:** mean-reversion и вынос параметров ботов в Postgres
  (`bot_config`, jsonb), правка «на лету».
- **Масштабирование:** несколько инструментов и партиций (сейчас один `GLT`, 1 партиция).
- **Надёжность:** DLQ / retry-topic, Schema Registry (Avro), транзакции/EOS.
- **Тесты:** интеграционные на Testcontainers (реальные Kafka + Postgres, end-to-end и
  проверка идемпотентности).
- **Дашборд:** графики P&L во времени, история по ботам.
