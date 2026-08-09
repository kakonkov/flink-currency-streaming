# Flink Currency Streaming

Учебный production-like проект потоковой обработки данных на **Apache Flink + Apache Kafka + Java 17**.

Проект моделирует упрощённую систему обработки финансовых транзакций в реальном времени:

- транзакции непрерывно поступают в Kafka;
- курсы валют поступают отдельным Kafka-потоком;
- Apache Flink читает оба потока;
- актуальный курс валют хранится во Flink Broadcast State;
- суммы транзакций конвертируются в EUR;
- по каждому аккаунту рассчитываются агрегированные метрики;
- результаты записываются обратно в Kafka;
- некорректные сообщения отправляются в Dead Letter Queue;
- состояние приложения защищено механизмом checkpointing;
- Kafka sinks работают с гарантией `EXACTLY_ONCE`;
- проект автоматически собирается и тестируется через GitHub Actions.

Проект создан для практического изучения архитектуры real-time Data Engineering и основных production-механизмов Apache Flink.

---

# Что изучается в проекте

Основная цель проекта — не просто передать сообщение:

```text
Kafka → Flink → Kafka
```

а постепенно построить полноценный stateful streaming pipeline.

В проекте реализованы:

- Kafka Producer;
- Kafka Consumer через Flink Kafka Source;
- Kafka Sink;
- динамический поток курсов валют;
- Broadcast State;
- Keyed Stream;
- Event Time;
- Watermarks;
- Tumbling Windows;
- оконные агрегации;
- Checkpointing;
- Restart Strategy;
- Exactly-Once Kafka Sink;
- Dead Letter Queue;
- Flink Side Outputs;
- внешняя конфигурация;
- структурированное логирование;
- Unit Tests;
- Maven build;
- GitHub Actions CI.

---

# Архитектура

Общая схема приложения:

```text
                              ┌─────────────────────────┐
                              │  ExchangeRateProducer   │
                              └────────────┬────────────┘
                                           │
                                           ▼
                                  Kafka topic
                                 exchange-rates
                                           │
                                           ▼
                                ┌────────────────────┐
                                │  Broadcast State   │
                                └──────────┬─────────┘
                                           │
                                           │
┌──────────────────────┐                   │
│ TransactionProducer  │                   │
└──────────┬───────────┘                   │
           │                               │
           ▼                               ▼
    Kafka topic                   ┌─────────────────────┐
    transactions ────────────────►│                     │
                                  │    Apache Flink     │
                                  │                     │
                                  │ Transaction Parser  │
                                  │        ↓            │
                                  │ Currency Conversion │
                                  │        ↓            │
                                  │ Event Time          │
                                  │        ↓            │
                                  │ Watermarks          │
                                  │        ↓            │
                                  │ KeyBy(accountId)    │
                                  │        ↓            │
                                  │ Tumbling Window     │
                                  │        ↓            │
                                  │ Aggregation         │
                                  │                     │
                                  └──────────┬──────────┘
                                             │
                  ┌──────────────────────────┼─────────────────────────┐
                  │                          │                         │
                  ▼                          ▼                         ▼
        converted-transactions     transaction-metrics       transactions-dlq
                  │                          │                         │
                  ▼                          ▼                         ▼
           converted data          account statistics          invalid data
```

---

# Поток обработки данных

## 1. Генерация транзакций

`TransactionProducer` имитирует внешний источник финансовых операций.

Producer генерирует сообщения и отправляет их в Kafka topic:

```text
transactions
```

Пример сообщения:

```json
{
  "transactionId": "tx-1001",
  "accountId": "acc-10",
  "amount": 1000.0,
  "currency": "DKK",
  "timestamp": 1786277000000
}
```

Основные поля:

| Поле | Описание |
|---|---|
| `transactionId` | уникальный идентификатор транзакции |
| `accountId` | идентификатор аккаунта |
| `amount` | сумма операции |
| `currency` | исходная валюта |
| `timestamp` | время события |

---

## 2. Динамический поток курсов валют

Курс валют не зашит в код обработки транзакций.

Отдельный producer:

```text
ExchangeRateProducer
```

публикует изменения курса в Kafka topic:

```text
exchange-rates
```

Например:

```json
{
  "sourceCurrency": "DKK",
  "targetCurrency": "EUR",
  "rate": 0.134,
  "timestamp": 1786277000000
}
```

Курс может изменяться во время работы приложения:

```text
DKK → EUR = 0.1325

через некоторое время

DKK → EUR = 0.1341

ещё позже

DKK → EUR = 0.1337
```

Flink получает эти изменения без необходимости перезапускать streaming job.

---

# Broadcast State

Для хранения актуальных курсов используется **Flink Broadcast State**.

Поток курсов:

```text
exchange-rates
```

broadcast'ится на оператор обработки транзакций.

Упрощённо состояние выглядит так:

```text
Broadcast State

DKK-EUR → ExchangeRate(rate=0.134)
USD-EUR → ExchangeRate(rate=0.86)
...
```

Основной transaction stream получает доступ к этому состоянию.

```text
Transaction
     │
     │ currency = DKK
     ▼
lookup "DKK-EUR"
     │
     ▼
Broadcast State
     │
     ▼
rate = 0.134
```

Это позволяет использовать динамически изменяемые reference data при обработке основного потока.

---

# Currency Conversion

После получения курса выполняется конвертация суммы.

Например:

```text
amount = 1000 DKK
rate   = 0.134
```

Результат:

```text
1000 × 0.134 = 134 EUR
```

Бизнес-логика конвертации вынесена в:

```text
CurrencyConverter
```

что позволяет тестировать её независимо от Flink runtime.

Пример выходного объекта:

```json
{
  "transactionId": "tx-1001",
  "accountId": "acc-10",
  "originalAmount": 1000.0,
  "originalCurrency": "DKK",
  "convertedAmount": 134.0,
  "targetCurrency": "EUR",
  "exchangeRate": 0.134,
  "timestamp": 1786277000000
}
```

Результаты отправляются в:

```text
converted-transactions
```

---

# Event Time

Для streaming-систем важно различать время обработки и реальное время события.

В проекте используется **Event Time**.

Timestamp берётся непосредственно из:

```text
Transaction.timestamp
```

Таким образом, Flink строит временные окна не по моменту получения сообщения, а по времени возникновения самой транзакции.

Это важно, потому что события могут приходить с задержкой.

Например:

```text
Event A timestamp: 10:00:01
Event B timestamp: 10:00:05
Event C timestamp: 10:00:03
```

Kafka может доставить их:

```text
A
B
C
```

хотя по event time порядок:

```text
A
C
B
```

---

# Watermarks

Для обработки событий, пришедших не по порядку, используются **Watermarks**.

Watermark сообщает Flink приблизительную границу event time, до которой большинство событий уже должно было поступить.

Допустимое опоздание настраивается параметром:

```text
WATERMARK_OUT_OF_ORDER_SECONDS
```

Это позволяет корректно работать с out-of-order событиями.

---

# Keyed Stream

После конвертации транзакции группируются по:

```text
accountId
```

То есть используется логика:

```text
.keyBy(ConvertedTransaction::getAccountId)
```

После `keyBy` все события одного аккаунта логически обрабатываются вместе.

Например:

```text
acc-1 → transaction 1
acc-2 → transaction 2
acc-1 → transaction 3
acc-3 → transaction 4
acc-1 → transaction 5
```

после keyBy:

```text
acc-1
 ├── transaction 1
 ├── transaction 3
 └── transaction 5

acc-2
 └── transaction 2

acc-3
 └── transaction 4
```

---

# Window Aggregation

Поток агрегируется по временным окнам.

Размер окна задаётся конфигурацией:

```text
WINDOW_SIZE_MINUTES
```

Например, при окне 5 минут:

```text
12:00 ───────── 12:05
12:05 ───────── 12:10
12:10 ───────── 12:15
```

Для каждого:

```text
accountId + window
```

рассчитываются:

```text
transactionCount
totalAmountEur
averageAmountEur
```

Пример:

```json
{
  "accountId": "acc-1",
  "windowStart": 1786276200000,
  "windowEnd": 1786276500000,
  "transactionCount": 22,
  "totalAmountEur": 7723.216999999998,
  "averageAmountEur": 351.0553181818181
}
```

Результаты записываются в Kafka topic:

```text
transaction-metrics
```

---

# Dead Letter Queue

Streaming pipeline не должен полностью падать из-за одного некорректного сообщения.

Поэтому в проекте реализован **Dead Letter Queue (DLQ)**.

При получении сообщения:

```text
Kafka transactions
        │
        ▼
TransactionParserFunction
        │
        ├── valid JSON ─────► main stream
        │
        └── invalid JSON ───► side output
                                  │
                                  ▼
                         transactions-dlq
```

Например, сообщение:

```json
{
  "transactionId": "broken-002",
  "accountId": "acc-1",
  "amount": "NOT_A_NUMBER",
  "currency": "DKK",
  "timestamp": 1786277000000
}
```

невозможно преобразовать в `Transaction`, потому что:

```text
amount
```

ожидается как число.

Вместо падения job создаётся:

```text
DeadLetterMessage
```

с информацией:

```text
originalMessage
errorMessage
timestamp
```

и сообщение отправляется в:

```text
transactions-dlq
```

Это позволяет отдельно анализировать ошибочные данные.

---

# Checkpointing

Apache Flink является stateful stream processor.

Для восстановления состояния после сбоя используется **Checkpointing**.

Периодически Flink создаёт согласованный snapshot состояния streaming job.

Упрощённо:

```text
Kafka
  │
  ▼
Flink
  │
  ├── Kafka offsets
  ├── Broadcast State
  ├── Window State
  └── Operator State
          │
          ▼
      Checkpoint
```

В локальной среде checkpoints сохраняются в директорию:

```text
checkpoints/
```

Пример:

```text
checkpoints
└── <job-id>
    ├── chk-1
    ├── chk-2
    ├── shared
    └── taskowned
```

Checkpoint interval, timeout и другие параметры вынесены в конфигурацию.

---

# Fault Tolerance

Checkpointing используется совместно с Restart Strategy.

Если Flink job падает, система может:

```text
Failure
   │
   ▼
Restart
   │
   ▼
Load checkpoint
   │
   ▼
Restore state
   │
   ▼
Continue processing
```

Во время разработки этот механизм дополнительно проверялся controlled failure тестом: приложение намеренно падало после успешного checkpoint и затем восстанавливалось из сохранённого состояния.

Тестовый механизм намеренного падения был удалён из финальной runtime-версии приложения.

---

# Exactly Once

Kafka sinks настроены с:

```java
DeliveryGuarantee.EXACTLY_ONCE
```

Flink координирует Kafka transactions со своими checkpoints.

Упрощённо:

```text
process records
      │
      ▼
Kafka transaction
      │
      ▼
Flink checkpoint
      │
      ▼
checkpoint successful?
      │
    YES
      │
      ▼
commit Kafka transaction
```

Это защищает выходной поток от появления подтверждённых результатов незавершённой обработки при восстановлении job.

Для чтения результатов во время тестирования используется:

```text
isolation.level=read_committed
```

---

# Kafka Topics

В проекте используются следующие topics:

| Topic | Назначение |
|---|---|
| `transactions` | входящие транзакции |
| `exchange-rates` | изменения курсов валют |
| `converted-transactions` | сконвертированные транзакции |
| `transaction-metrics` | оконные агрегаты по аккаунтам |
| `transactions-dlq` | ошибочные сообщения |

---

# Configuration

Настройки приложения централизованы в:

```text
src/main/java/com/konkov/streaming/config/AppConfig.java
```

Основные параметры:

```text
KAFKA_BOOTSTRAP_SERVERS

TRANSACTIONS_TOPIC
EXCHANGE_RATES_TOPIC
CONVERTED_TRANSACTIONS_TOPIC
TRANSACTION_METRICS_TOPIC
TRANSACTIONS_DLQ_TOPIC

TRANSACTIONS_CONSUMER_GROUP
EXCHANGE_RATES_CONSUMER_GROUP

CHECKPOINT_DIRECTORY
CHECKPOINT_INTERVAL_MS
CHECKPOINT_MIN_PAUSE_MS
CHECKPOINT_TIMEOUT_MS

RESTART_ATTEMPTS
RESTART_DELAY_SECONDS

TARGET_CURRENCY

WINDOW_SIZE_MINUTES
WATERMARK_OUT_OF_ORDER_SECONDS
```

Это позволяет менять runtime-настройки без изменения основной processing logic.

---

# Technology Stack

Проект использует:

| Technology | Назначение |
|---|---|
| Java 17 | основной язык |
| Apache Flink 2.2.1 | stream processing |
| Apache Kafka | event streaming |
| Flink Kafka Connector | интеграция Flink и Kafka |
| Jackson | JSON serialization/deserialization |
| Maven | dependency management и build |
| Docker Compose | локальная Kafka infrastructure |
| JUnit 5 | unit testing |
| SLF4J | logging |
| Git | version control |
| GitHub Actions | CI |

---

# Project Structure

```text
flink-currency-streaming
│
├── .github
│   └── workflows
│       └── maven.yml
│
├── src
│   │
│   ├── main
│   │   └── java
│   │       └── com
│   │           └── konkov
│   │               └── streaming
│   │                   │
│   │                   ├── config
│   │                   │   └── AppConfig.java
│   │                   │
│   │                   ├── function
│   │                   │   ├── CurrencyConversionFunction.java
│   │                   │   └── TransactionParserFunction.java
│   │                   │
│   │                   ├── model
│   │                   │   ├── Transaction.java
│   │                   │   ├── ConvertedTransaction.java
│   │                   │   ├── ExchangeRate.java
│   │                   │   ├── AccountTransactionMetrics.java
│   │                   │   └── DeadLetterMessage.java
│   │                   │
│   │                   ├── producer
│   │                   │   ├── TransactionProducer.java
│   │                   │   └── ExchangeRateProducer.java
│   │                   │
│   │                   ├── service
│   │                   │   └── CurrencyConverter.java
│   │                   │
│   │                   └── StreamingApplication.java
│   │
│   └── test
│       └── java
│           └── com
│               └── konkov
│                   └── streaming
│                       ├── TransactionJsonTest.java
│                       ├── TransactionParserFunctionTest.java
│                       └── CurrencyConverterTest.java
│
├── docker-compose.yml
├── pom.xml
├── README.md
└── .gitignore
```

---

# Локальный запуск

## Требования

Для запуска необходимы:

```text
Java 17+
Maven
Docker
Docker Compose
Git
```

Проверить Java:

```bash
java -version
```

Проверить Maven:

```bash
mvn -version
```

Проверить Docker:

```bash
docker --version
```

---

## 1. Запуск Kafka

Из корня проекта:

```bash
docker compose up -d
```

Проверить контейнеры:

```bash
docker ps
```

---

## 2. Проверка Kafka topics

```bash
docker exec -it flink-kafka \
  /opt/kafka/bin/kafka-topics.sh \
  --list \
  --bootstrap-server localhost:9092
```

Ожидаемые topics:

```text
transactions
exchange-rates
converted-transactions
transaction-metrics
transactions-dlq
```

---

## 3. Запуск Exchange Rate Producer

Запустить:

```text
ExchangeRateProducer
```

Producer начнёт публиковать изменения курса:

```text
DKK → EUR
```

в:

```text
exchange-rates
```

---

## 4. Запуск Transaction Producer

Запустить:

```text
TransactionProducer
```

Producer начнёт генерировать транзакции и отправлять их в:

```text
transactions
```

---

## 5. Запуск Flink

Запустить:

```text
StreamingApplication
```

После запуска pipeline:

```text
transactions ───────┐
                    │
                    ▼
                  Flink ─────► converted-transactions
                    │
exchange-rates ─────┤
                    │
                    ├────────► transaction-metrics
                    │
                    └────────► transactions-dlq
```

---

# Проверка результатов

## Converted Transactions

```bash
docker exec -it flink-kafka \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic converted-transactions \
  --from-beginning \
  --consumer-property isolation.level=read_committed
```

---

## Transaction Metrics

```bash
docker exec -it flink-kafka \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic transaction-metrics \
  --from-beginning \
  --consumer-property isolation.level=read_committed
```

---

## Dead Letter Queue

```bash
docker exec -it flink-kafka \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic transactions-dlq \
  --from-beginning \
  --consumer-property isolation.level=read_committed
```

---

# Tests

Для тестирования используется **JUnit 5**.

Запуск тестов:

```bash
mvn clean test
```

Полная Maven verification:

```bash
mvn clean verify
```

На текущем этапе реализовано 5 тестов.

### TransactionJsonTest

Проверяет:

```text
valid JSON
    ↓
Transaction
```

и:

```text
invalid amount
    ↓
Jackson exception
```

### TransactionParserFunctionTest

Проверяет реальную Flink processing function:

```text
invalid transaction
       ↓
TransactionParserFunction
       ↓
DeadLetterMessage
       ↓
DLQ side output
```

### CurrencyConverterTest

Проверяет бизнес-логику конвертации:

```text
1000 DKK × 0.134 = 134 EUR
```

и корректную работу с дробными суммами.

Текущий результат:

```text
Tests run: 5
Failures: 0
Errors: 0
Skipped: 0

BUILD SUCCESS
```

---

# Continuous Integration

Для проекта настроен **GitHub Actions CI**.

Workflow:

```text
.github/workflows/maven.yml
```

При:

```text
git push
```

или создании Pull Request GitHub автоматически:

```text
checkout repository
       ↓
install Java 17
       ↓
restore Maven cache
       ↓
mvn clean verify
       ↓
run JUnit tests
       ↓
build JAR
```

Если тест или компиляция падают, CI build также считается failed.

---

# Build

Сборка:

```bash
mvn clean package
```

или:

```bash
mvn clean verify
```

После успешной сборки:

```text
target/flink-currency-streaming-1.0-SNAPSHOT.jar
```

---

# Что демонстрирует проект

С точки зрения Data Engineering проект демонстрирует путь от простого event streaming к stateful stream processing:

```text
Kafka Producer
      ↓
Kafka Topic
      ↓
Flink Source
      ↓
Deserialization
      ↓
DLQ
      ↓
Broadcast State
      ↓
Stateful Processing
      ↓
Event Time
      ↓
Watermarks
      ↓
KeyBy
      ↓
Windows
      ↓
Aggregation
      ↓
Checkpointing
      ↓
Exactly Once
      ↓
Kafka Sink
```

---

# Возможные дальнейшие улучшения

Следующие этапы развития проекта:

- integration tests;
- Testcontainers;
- Dockerized Flink cluster;
- Prometheus;
- Grafana;
- Kafka Schema Registry;
- Avro / Protobuf;
- multiple currencies;
- Kafka partitioning strategy;
- production checkpoint storage;
- Savepoints;
- monitoring;
- alerting;
- Kubernetes deployment.

---

# Purpose of the Project

This project is a practical implementation of a **stateful real-time streaming pipeline** using Apache Flink and Apache Kafka.

It demonstrates how a streaming application can combine:

- transactional event streams;
- dynamic reference data;
- stateful processing;
- event-time semantics;
- windowed aggregations;
- fault tolerance;
- exactly-once delivery;
- dead-letter handling;
- automated testing;
- continuous integration.

The project is intended as a hands-on Data Engineering example rather than a production financial system.