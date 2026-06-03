# K1 — Hello, Kafka

> Рабочий лист модуля. **Код пишешь ты — решения здесь нет.** Застрял → скажи в чат
> дозу: `вопрос` (наводящий вопрос) · `намёк` (одна строчка, без кода) · `разбор`
> (вместе, по явной просьбе). В конце заполни «Заметки» и отметь прогресс в `LEARNING.md`.
>
> **Шатается основа** (что такое продьюсер, топик, offset, группа, философия Kafka)?
> → [`../theory/kafka-fundamentals.md`](../theory/kafka-fundamentals.md). Worksheet — про
> «делай», теория — про «что это и почему».

## Цель
Один процесс-**продьюсер** раз в секунду шлёт строку в топик; другой процесс-**консьюмер**
её получает и печатает. Всё. Результат ты представляешь — путь нащупываешь сам.

## Теория-доза (достаточно, чтобы начать не уходя в гугл)
Kafka-клиент — две независимые программы. Каждая настраивается через `java.util.Properties`
и ходит на брокер `localhost:9092`.

**Продьюсер**
- `KafkaProducer<K, V>`. Ключи свойств — константы из `ProducerConfig`:
  - `BOOTSTRAP_SERVERS_CONFIG` → `"localhost:9092"`
  - `KEY_SERIALIZER_CLASS_CONFIG`, `VALUE_SERIALIZER_CLASS_CONFIG` →
    `org.apache.kafka.common.serialization.StringSerializer` (удобно: `StringSerializer.class.getName()`)
- Отправка: `producer.send(new ProducerRecord<>(topic, key, value))`. `key` можно `null`.
  Возвращает `Future<RecordMetadata>` — пока игнорь.
- Цикл + `Thread.sleep(1000)`. В конце `producer.close()` (дофлашит).

**Консьюмер**
- `KafkaConsumer<K, V>`. Ключи из `ConsumerConfig`:
  - `BOOTSTRAP_SERVERS_CONFIG` → то же
  - `KEY_DESERIALIZER_CLASS_CONFIG`, `VALUE_DESERIALIZER_CLASS_CONFIG` → `StringDeserializer`
  - `GROUP_ID_CONFIG` → любая строка, напр. `"k1"`
  - `AUTO_OFFSET_RESET_CONFIG` → `"earliest"` (иначе при первом старте не увидишь уже лежащее)
- `consumer.subscribe(List.of(topic))`
- **Poll-loop** — сердце консьюмера:
  `while (true) { var records = consumer.poll(Duration.ofMillis(500)); for (var r : records) {…} }`
- Топик создавать не надо (авто-создание включено). Назови, напр., `"hello"`.

## Разгон (это трение инфры, не учёба — просто сделать)
1. `docker compose up -d` → открой http://localhost:8090 (kafka-ui). Кластер `playground` живой, топиков нет.
2. Создай руками `src/main/java/playground/k1/ProducerApp.java`: первой строкой `package playground.k1;`,
   внутри обычный `public static void main(...)`, который пока просто печатает `"alive"`.
3. `./gradlew runClass -Pm=playground.k1.ProducerApp` → увидел `alive`. Труба «написал → собралось → запустилось» работает.

## Что пишешь сам (тут начинается разведка)
- **ProducerApp**: наполни `main` настоящим продьюсером (Properties → KafkaProducer → `send` в цикле).
  Структуру нащупай сам — имена классов и ключей выше.
- **ConsumerApp** (`src/main/java/playground/k1/ConsumerApp.java`): Properties → KafkaConsumer → `subscribe` → poll-loop с печатью.

## Как запустить (три терминала)
```powershell
docker compose up -d                               # Kafka + kafka-ui
./gradlew runClass -Pm=playground.k1.ConsumerApp   # сначала консьюмер (слушает)
./gradlew runClass -Pm=playground.k1.ProducerApp   # потом продьюсер (льёт)
```
Параллельно смотри топик `hello` в kafka-ui — сообщения должно быть видно глазами.

## Чеклист
- [ ] брокер поднят, kafka-ui открыт (топиков пока нет)
- [ ] `runClass` запускает тривиальный `main` (печатает `alive`)
- [ ] продьюсер льёт в топик `hello` — видно в kafka-ui
- [ ] консьюмер печатает приходящие сообщения
- [ ] могу словами объяснить путь от `send` до печати

## Критерий «понял»
Оно живое, и ты объясняешь **путь от `send` до печати**: что улетело в брокер, где осело,
почему консьюмер это увидел (и при чём здесь `group.id` и `auto.offset.reset`).

## Заметки (заполнить в конце)
- что щёлкнуло:
- где затык / что было неочевидно:
- вопросы на потом:
