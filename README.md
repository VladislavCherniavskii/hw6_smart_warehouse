# Домашнее задание №6 — Smart Warehouse

Event-driven система управления складом на **Kafka + Avro Schema Registry + Cassandra (3 ноды)**. Consumer поддерживает at-least-once delivery, идемпотентность, обработку событий вне порядка, DLQ, Prometheus/Grafana и эволюцию Avro-схемы V1 → V2.

## 1. Архитектура

```mermaid
flowchart LR
    Client[WMS client / curl] --> WMS[WMS Producer API]
    WMS --> SR[Schema Registry]
    WMS --> K[(Kafka: warehouse-events)]
    K --> C[Warehouse State Consumer]
    C -->|logged batch, QUORUM| DB[(Cassandra RF=3)]
    C -->|processing failure| DLQ[(warehouse-events-dlq)]
    C -->|/metrics| P[Prometheus]
    P --> G[Grafana]
```

Сервисы поднимаются из одного `docker-compose.yml`. Cassandra состоит из `cassandra-1`, `cassandra-2`, `cassandra-3`. Миграция CQL и регистрация обеих Avro-схем выполняются отдельными init-сервисами до запуска consumer/WMS.

## 2. Запуск

Требуется Docker Engine и Docker Compose v2. Для Cassandra-кластера желательно выделить Docker не менее 4 CPU и 6–8 GB RAM.

```bash
cp .env.example .env
docker compose up --build -d
```

Первый запуск может занять несколько минут: Cassandra запускает три JVM-ноды, затем применяются миграции.

Проверить состояние:

```bash
docker compose ps
docker compose logs -f consumer
```

Полезные адреса:

| Сервис | Адрес |
|---|---|
| WMS API | http://localhost:8000 |
| Swagger UI | http://localhost:8000/docs |
| Consumer health | http://localhost:9100/health |
| Consumer metrics | http://localhost:9100/metrics |
| Prometheus | http://localhost:9090 |
| Grafana | http://localhost:3000 |
| Schema Registry | http://localhost:8081 |
| Kafka (host listener) | localhost:29092 |
| Cassandra CQL (node 1) | localhost:9042 |

Grafana по умолчанию: `admin / admin` (значения можно изменить в `.env`). В Compose используется внутренний listener Kafka `kafka:9092`; адрес `localhost:29092` предназначен для клиентских приложений на хосте.

## 3. Публикация событий

WMS — HTTP producer. Он добавляет `event_id` и `event_timestamp`, сериализует событие в Avro и публикует его в `warehouse-events`. `schema_version` задаёт версию wire-схемы (`v1` или `v2`). Полная доменная валидация выполняется consumer, поэтому невалидное событие можно намеренно отправить для проверки DLQ.

### Пример PRODUCT_RECEIVED (V1)

```bash
curl -X POST 'http://localhost:8000/events?schema_version=v1' \
  -H 'Content-Type: application/json' \
  -d '{
    "event_id": "receive-sku-001-001",
    "event_type": "PRODUCT_RECEIVED",
    "event_timestamp": "2026-12-03T10:00:00Z",
    "product_id": "SKU-001",
    "zone_id": "ZONE-A",
    "quantity": 100
  }'
```

### Пример PRODUCT_RECEIVED (V2, supplier_id)

```bash
curl -X POST 'http://localhost:8000/events?schema_version=v2' \
  -H 'Content-Type: application/json' \
  -d '{
    "event_id": "receive-sku-002-001",
    "event_type": "PRODUCT_RECEIVED",
    "event_timestamp": "2026-12-03T10:01:00Z",
    "product_id": "SKU-002",
    "zone_id": "ZONE-A",
    "quantity": 50,
    "supplier_id": "SUP-001"
  }'
```

### Поддерживаемые типы событий

`PRODUCT_RECEIVED`, `PRODUCT_SHIPPED`, `PRODUCT_MOVED`, `PRODUCT_RESERVED`, `PRODUCT_RELEASED`, `INVENTORY_COUNTED`, `ORDER_CREATED`, `ORDER_COMPLETED`.

Примеры остальных форматов:

```json
{"event_id":"ship-1","event_type":"PRODUCT_SHIPPED","event_timestamp":"2026-12-03T10:02:00Z","product_id":"SKU-001","zone_id":"ZONE-A","quantity":10}
```

```json
{"event_id":"move-1","event_type":"PRODUCT_MOVED","event_timestamp":"2026-12-03T10:03:00Z","product_id":"SKU-001","from_zone_id":"ZONE-A","to_zone_id":"ZONE-B","quantity":20}
```

```json
{"event_id":"reserve-1","event_type":"PRODUCT_RESERVED","event_timestamp":"2026-12-03T10:04:00Z","product_id":"SKU-001","zone_id":"ZONE-A","quantity":5}
```

```json
{"event_id":"release-1","event_type":"PRODUCT_RELEASED","event_timestamp":"2026-12-03T10:05:00Z","product_id":"SKU-001","zone_id":"ZONE-A","quantity":2}
```

```json
{"event_id":"count-1","event_type":"INVENTORY_COUNTED","event_timestamp":"2026-12-03T10:06:00Z","product_id":"SKU-001","zone_id":"ZONE-A","counted_quantity":42}
```

```json
{"event_id":"order-created-1","event_type":"ORDER_CREATED","event_timestamp":"2026-12-03T10:07:00Z","order_id":"ORDER-001","items":[{"product_id":"SKU-001","zone_id":"ZONE-A","quantity":3}]}
```

```json
{"event_id":"order-completed-1","event_type":"ORDER_COMPLETED","event_timestamp":"2026-12-03T10:08:00Z","order_id":"ORDER-001","product_id":"SKU-001"}
```

Для `ORDER_CREATED` каждая позиция содержит `product_id`, `zone_id`, `quantity`. `ORDER_COMPLETED` находит ранее сохранённые позиции заказа. Для однопродуктового заказа рекомендуется передавать `product_id` и в событии завершения: producer использует его как Kafka key и сохраняет порядок событий этого товара в одной partition.

### Автоматический E2E demo

```bash
curl -X POST http://localhost:8000/demo
```

Endpoint публикует приёмку, резерв, перемещение, отгрузку и создание/завершение заказа для уникального SKU. Первая приёмка отправляется по V2, остальные события — по V1.

## 4. Проверка состояния в Cassandra

Подключиться к CQL shell:

```bash
docker exec -it cassandra-1 cqlsh
```

Запросы из задания:

```sql
SELECT * FROM warehouse.inventory_by_product_zone
WHERE product_id = 'SKU-001' AND zone_id = 'ZONE-A';

SELECT * FROM warehouse.inventory_by_product
WHERE product_id = 'SKU-001';

SELECT * FROM warehouse.inventory_by_zone
WHERE zone_id = 'ZONE-A';

SELECT * FROM warehouse.event_history
WHERE product_id = 'SKU-001';

SELECT * FROM warehouse.processed_events
WHERE event_id = 'receive-sku-001-001';
```

Таблицы `inventory_by_product_zone`, `inventory_by_product` и `inventory_by_zone` обновляются одним logged batch. `supplier_id` хранится в `inventory_by_product_zone`; для V1-события поле записывается как `null`, для V2 — как переданное значение.

## 5. Модель данных Cassandra

| Таблица | Partition key | Clustering key | Сценарий доступа |
|---|---|---|---|
| `inventory_by_product_zone` | `product_id` | `zone_id` | Остаток товара по конкретным зонам; запрос по product + zone |
| `inventory_by_product` | `product_id` | — | Агрегированный остаток товара по складу |
| `inventory_by_zone` | `zone_id` | `product_id` | Все товары в конкретной зоне |
| `processed_events` | `event_id` | — | Дедупликация по event_id |
| `event_history` | `product_id` | `event_timestamp`, `event_id` | Аудит событий товара, новые события первыми |
| `orders_by_id` | `order_id` | — | Статус заказа |
| `order_items_by_id` | `order_id` | `product_id`, `zone_id` | Позиции заказа при завершении |

Схема денормализована под конкретные запросы. JOIN не используется. Агрегированная таблица нужна, чтобы не сканировать все зоны для получения остатка товара. Обратный индекс по зоне хранится отдельно, поскольку Cassandra не предназначена для произвольных фильтров по колонкам.

Keyspace использует `NetworkTopologyStrategy` с replication factor 3 в `datacenter1`. Все записи выполняются с `QUORUM`; чтения по умолчанию также с `QUORUM`. Для более быстрого, но потенциально менее свежего чтения можно задать `CASSANDRA_READ_CONSISTENCY=ONE` в `.env` и пересоздать consumer. При RF=3, запись QUORUM и чтение QUORUM обеспечивают пересечение множеств реплик; при ONE приоритет отдаётся latency, а чтение может увидеть более старую реплику.

## 6. Надёжность и семантика обработки

### At-least-once и idempotency

- `enable.auto.commit=false`, `enable.auto.offset.store=false`.
- Consumer обновляет Cassandra до commit offset.
- Offset коммитится синхронно только после успешной записи или успешной доставки события в DLQ.
- `event_id` проверяется в `processed_events`.
- Запись marker `processed_events` и обновления всех проекций входят в один logged batch. При сбое после записи batch, но до Kafka commit, повторная доставка обнаруживает marker и не применяет изменение повторно.
- Consumer обрабатывает сообщения последовательно в одном экземпляре. Это важно для read-modify-write логики остатков; для горизонтального масштабирования понадобятся согласованное распределение операций по product key и дополнительная защита от конкурентных обновлений.

### Согласованность таблиц

Для одного события готовится `BatchStatement(batch_type=LOGGED, consistency_level=QUORUM)`. В него входят изменения всех затронутых зон, агрегат товара, индекс зоны, история и marker обработанного события. Logged batch в Cassandra обеспечивает атомарное применение набора мутаций через batch log (с eventual completion при восстановлении); это не транзакционная изоляция и не замена условным обновлениям при конкурентной записи.

### События вне порядка

`inventory_by_product.last_event_timestamp` содержит timestamp последнего применённого события товара. Событие применяется только при `event_timestamp > last_event_timestamp`. Старое или равное по времени событие отмечается как `ignored_stale` в `processed_events` и не меняет остатки. Для события заказа правило проверяется для всех затронутых товаров; если хотя бы один товар уже имеет более новую версию, весь заказ пропускается как stale.

### Dead Letter Queue

Невалидное событие `PRODUCT_SHIPPED` с отрицательным `quantity`:

```bash
curl -X POST 'http://localhost:8000/events?schema_version=v1' \
  -H 'Content-Type: application/json' \
  -d '{"event_id":"bad-shipment-1","event_type":"PRODUCT_SHIPPED","event_timestamp":"2026-12-03T11:00:00Z","product_id":"SKU-001","zone_id":"ZONE-A","quantity":-5}'
```

Посмотреть DLQ:

```bash
docker exec -it warehouse-kafka kafka-console-consumer \
  --bootstrap-server kafka:9092 \
  --topic warehouse-events-dlq \
  --from-beginning
```

Сообщение DLQ содержит `original_event` (или base64 исходного payload при ошибке Avro-декодирования), `error_reason`, `error_code`, `failed_at`, topic/partition/offset и Kafka key. Consumer продолжает читать следующие сообщения. Если DLQ недоступна, исходный offset не коммитится и consumer делает seek к этому offset.

## 7. Cassandra cluster и проверка отказоустойчивости

```bash
docker exec -it cassandra-1 nodetool status
```

Должны отображаться три ноды `UN`. Проверка поведения при потере одной ноды:

```bash
docker stop cassandra-2
# Отправьте новое PRODUCT_RECEIVED / PRODUCT_SHIPPED и проверьте состояние.
docker start cassandra-2

docker exec -it cassandra-1 nodetool status
```

При RF=3 и consistency QUORUM для записи/чтения достаточно двух доступных реплик. После возвращения нода должна снова присоединиться к кластеру; для проверки восстановления и синхронизации можно посмотреть `nodetool status` и `nodetool netstats`.

## 8. Метрики, health и Grafana

Consumer предоставляет:

- `consumer_lag{partition="..."}` — latest offset минус committed offset;
- `events_processed_total{event_type="..."}` — counter обработанных событий;
- `event_processing_duration_seconds` — histogram времени обработки;
- `cassandra_write_errors_total` — counter ошибок Cassandra.

```bash
curl -i http://localhost:9100/health
curl http://localhost:9100/metrics
```

`/health` возвращает `200`, когда Kafka и Cassandra доступны, и `503`, если одна из зависимостей недоступна. Prometheus собирает метрики с `consumer:9100` каждые 5 секунд. Grafana автоматически загружает dashboard **Smart Warehouse - Consumer Overview** с панелями consumer lag, throughput и Cassandra write errors. В Prometheus также настроены правила `WarehouseConsumerLagHigh` (lag > 100 в течение 2 минут) и `CassandraWriteErrors`.

## 9. Schema Evolution: V1 → V2

Schema Registry subject: `warehouse-event-value`.

- V1 содержит базовые поля складского события.
- V2 добавляет `supplier_id` с типом ` ["null", "string"] ` и `default: null`.
- Для subject включён режим совместимости `BACKWARD`.
- `scripts/register_schemas.py` регистрирует V1 и V2 при старте до запуска producer/consumer.
- Каждое сообщение имеет Confluent wire format с schema ID. Consumer получает writer schema по ID и распознаёт V1/V2 по наличию поля `supplier_id`.
- При чтении V1 consumer дополняет объект `supplier_id=None`; V2 передаёт поле в Cassandra.

Посмотреть зарегистрированные версии:

```bash
curl http://localhost:8081/subjects/warehouse-event-value/versions
curl http://localhost:8081/subjects/warehouse-event-value/versions/1
curl http://localhost:8081/subjects/warehouse-event-value/versions/2
curl http://localhost:8081/config/warehouse-event-value
```

Пошаговое добавление следующей версии: добавить поле с безопасным default в `common/schema.py`; зарегистрировать схему в Schema Registry под тем же subject; проверить backward compatibility; обновить сериализацию/десериализацию и модель Cassandra миграцией; добавить consumer-логику с default для старых событий; протестировать обе версии одновременно.

## 10. Проверки проекта

После сборки образа unit tests можно запустить так:

```bash
docker compose run --rm --no-deps consumer python -m unittest discover -s tests -v
```

Проверить логи обработки:

```bash
docker compose logs -f consumer
```

Остановить окружение:

```bash
docker compose down
```

Удалить и данные Kafka/Cassandra/Prometheus/Grafana:

```bash
docker compose down -v
```

> Важно: в текущей среде выполнения проекта Docker Engine не был доступен, поэтому контейнерный E2E запуск, фактическое объединение Cassandra ring и проверка отказа ноды не выполнялись. Проект подготовлен с конфигурацией и проверками для запуска через Docker Compose; перед защитой рекомендуется прогнать команды из разделов 2, 7 и 10 на машине с Docker.
