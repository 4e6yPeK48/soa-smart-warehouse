# Smart Warehouse · SOA ДЗ‑6

WMS принимает складские события и публикует их в Kafka. Один consumer обновляет остатки, заказы и журнал в Cassandra. События одного склада идут в одну из трёх фиксированных партиций по ключу `warehouse_id`. Заказы и перемещения работают внутри склада.

```mermaid
flowchart LR
    WMS -->|warehouse_id| K["Kafka · warehouse-events"]
    K --> C["Consumer · warehouse-state-consumer"]
    R["Schema Registry"] -.-> WMS
    R -.-> C
    C --> DB["Cassandra · 3 узла"]
    C --> D["Kafka · warehouse-events-dlq"]
    K --> L["Lag exporter"]
    P["Prometheus"] -->|scrape| C
    P -->|scrape| L
    G["Grafana"] --> P
```

## Запуск

```sh
docker compose up --build -d --wait --wait-timeout 360
```

При первом старте Kafka и три Cassandra-узла поднимаются с пустыми томами. Init-контейнеры регистрируют Avro, создают топики и применяют CQL-миграции. Порты можно переопределить переменными `WMS_PORT`, `REGISTRY_PORT`, `CONSUMER_PORT`, `CASSANDRA_PORT`, `KAFKA_PORT`, `PROMETHEUS_PORT` и `GRAFANA_PORT`.

Для запуска приложения нужен Docker с Compose. Для `make check` и `make e2e` также нужны Go 1.26 и Bash. На стенде три JVM Cassandra, Kafka и Schema Registry, поэтому для чистого прогона стоит выделить Docker 8 ГиБ памяти.

| Сервис | Адрес при настройках по умолчанию |
|---|---|
| Swagger UI | [localhost:8080/swagger/](http://localhost:8080/swagger/) |
| OpenAPI | [localhost:8080/openapi.json](http://localhost:8080/openapi.json) |
| Consumer | [/health](http://localhost:8082/health) · [/metrics](http://localhost:8082/metrics) |
| Schema Registry | [localhost:8081/subjects](http://localhost:8081/subjects) |
| Prometheus | [localhost:9090](http://localhost:9090/) |
| Grafana | [Дашборд Smart Warehouse](http://localhost:3000/d/smart-warehouse) |

`POST /v1/events` возвращает `201` после подтверждения публикации. В ответе есть `event_id`, партиция, offset и версия схемы. Состояние Cassandra обновляется асинхронно. При `503` повторить запрос с тем же ID и содержимым. Идентификаторы склада, SKU, зон, заказа и поставщика занимают до 64 байт в UTF-8. Swagger UI содержит примеры всех событий, V1 и V2 приёмки и отгрузки с `quantity=-5` для DLQ. Для новой операции использовать новый UUID и актуальный `occurred_at`.

```sh
curl -fsS http://localhost:8080/v1/events --json '{
  "event_id": "00000000-0000-4000-8000-000000000001",
  "warehouse_id": "WH-A",
  "event_type": "PRODUCT_RECEIVED",
  "occurred_at": "2026-04-01T12:00:00Z",
  "product_id": "SKU-001",
  "zone_id": "ZONE-A",
  "quantity": 100,
  "schema_version": 2,
  "supplier_id": "SUP-001"
}'
```

## Чтение состояния

```sh
docker compose exec -T cassandra-1 cqlsh <<'CQL'
CONSISTENCY QUORUM;
SELECT * FROM warehouse.inventory_by_product_zone WHERE warehouse_id='WH-A' AND product_id='SKU-001' AND zone_id='ZONE-A';
SELECT * FROM warehouse.inventory_by_product WHERE warehouse_id='WH-A' AND product_id='SKU-001';
SELECT DISTINCT warehouse_id, product_id, total_available, total_reserved FROM warehouse.inventory_by_product WHERE warehouse_id='WH-A' AND product_id='SKU-001';
SELECT * FROM warehouse.inventory_by_zone WHERE warehouse_id='WH-A' AND zone_id='ZONE-A';
SELECT event_type, result, confirmed, schema_version, supplier_id FROM warehouse.events_by_id WHERE warehouse_id='WH-A' AND event_id=00000000-0000-4000-8000-000000000001;
CQL
```

| Представление | Ключ партиции | Кластеризация |
|---|---|---|
| Точный остаток SKU в зоне | `warehouse_id, product_id, zone_id` | — |
| Все зоны и итоги SKU | `warehouse_id, product_id` | `zone_id` |
| Все SKU зоны | `warehouse_id, zone_id` | `product_id` |
| Заказ | `warehouse_id, order_id` | — |
| Журнал исполнения | `warehouse_id, event_id` | — |

Полный ключ `(warehouse_id, product_id, zone_id)` даёт точечный запрос и распределяет пары SKU–зона по партициям. Запрос всех зон одного SKU читает одну партицию `(warehouse_id, product_id)`, где строки различаются по `zone_id`. Запрос всех SKU зоны использует обратную раскладку, одну партицию `(warehouse_id, zone_id)` со строками по `product_id`. Оба списка читаются без `ALLOW FILTERING`. `warehouse_id` разделяет остатки разных складов даже при совпадающих SKU и зонах.

Consumer рассчитывает изменения из точных остатков. Суммы по SKU хранятся в статических колонках и обновляются на разницу по затронутым зонам. У заказа сохраняются позиции и статус. `ORDER_CREATED` создаёт резерв только для нового заказа. `ORDER_COMPLETED` расходует этот резерв. `PRODUCT_RELEASED` возвращает в доступный остаток часть резерва от `PRODUCT_RESERVED`. `INVENTORY_COUNTED` заменяет доступный остаток.

Вместимость относится к справочнику зон WMS. В событиях зона задаётся через `zone_id`, по которому Consumer ведёт фактические остатки.

## Повтор, порядок и кворум

1. Consumer смотрит журнал события на `QUORUM`. Если событие подтверждено, повтор ограничивается commit Kafka. Если есть подготовленный план, consumer возобновляет его с сохранённым timestamp.
2. Для нового события consumer сравнивает `(occurred_at, offset)` со всеми затронутыми SKU и заказом. При равном времени порядок задаёт offset той же партиции. Устаревший перенос или заказ пропускается целиком.
3. Consumer сохраняет абсолютные значения в журнал, применяет один logged batch к проекциям и заказу, пишет `confirmed=true` на `QUORUM`, затем коммитит следующий offset. Cassandra timestamp равен константе плюс offset и сохраняет порядок мутаций при запоздалом повторе batch.
4. Для некорректной записи consumer публикует DLQ с причиной, исходным Avro в Base64 и координатами Kafka. После ACK DLQ бизнес-отказ валидного события сохраняется в журнале как `rejected` с `confirmed=true`. Только затем consumer коммитит входной offset. Повтор с тем же `event_id` сохраняет отказ. При временной ошибке запись остаётся на повтор.

Если DLQ-конверт превышает 900 КиБ, consumer сначала убирает декодированную копию JSON. Если сырой конверт всё ещё велик, он публикует его частями в формате `chunked-json` и ждёт ACK каждой части. После частичного сбоя consumer повторяет публикацию всего комплекта частей. Для восстановления сгруппировать части по Kafka key `topic:partition:offset` и `sha256` и выбрать полную группу со всеми индексами от нуля до `chunk_count - 1`. Декодировать `chunk_base64` и соединить байты по индексу. SHA-256 собранного JSON должен совпасть с `sha256`. Собранный конверт содержит исходный кадр целиком.

Logged batch восстанавливает все мутации после частичной записи. Изоляция прямых CQL-чтений действует в пределах партиции. На защите сверять три представления на `QUORUM` после `confirmed=true` и до следующего события. Протокол рассчитан на один записывающий consumer и фиксированную маршрутизацию. Для повторного чистого прогона использовать отдельный Compose-проект с новыми томами Kafka и Cassandra.

В Cassandra RF=3 в `dc1`. При `QUORUM` достаточно двух реплик для записи и двух для чтения, эти кворумы пересекаются. Чтение ждёт вторую реплику и обычно дольше `ONE`, где достаточно одной реплики, которая может вернуть старое значение. `ALL` требует все три. Отказ узла проверяется командами `docker compose stop cassandra-2` и `docker compose start cassandra-2`, состав кластера — `docker compose exec cassandra-1 nodetool status`. Kafka на учебном стенде использует один брокер.

Lag-exporter отдельно читает offsets всех партиций из Kafka. Lag — разница Kafka end offset и следующего подтверждённого offset группы. Для партиции без коммита берётся начальный offset. Алерт `WarehouseConsumerLagHigh` срабатывает после 15 секунд с lag больше 5 на партиции. Grafana использует этот ряд даже после остановки consumer.

Consumer отправляет heartbeat каждые 3 секунды. После запуска брокера координатор группы ждёт до 12 секунд, пока истечёт сессия потерянного участника. После назначения партиций consumer снова читает с сохранённой позиции группы.

## Следующая версия Avro

1. Добавить новую схему под тем же subject `warehouse-events-warehouse.events.ProductReceived` с совместимым полем и default. В V2 это nullable `supplier_id` с default `null`.
2. Проверить новую схему через Registry `POST /compatibility/subjects/<subject>/versions/latest`. Сохранить `BACKWARD` и предыдущие схемы в регистрации.
3. Добавить идемпотентную CQL-миграцию для нового поля, загрузить новый schema ID в consumer и привести обе версии к одному переходу. Затем разрешить выбор новой версии в WMS.
4. Отправить V1 → V2 → V1 в один топик с разными ID и сверить исходы и поля в журнале.

## E2E и отчёт для защиты

```sh
make check
make e2e
npm ci
make e2e-report
make e2e-open
```

`make e2e` создаёт отдельный Compose-проект, сохраняет результаты и диагностику в `artifacts/e2e/<run-id>/` и удаляет свои контейнеры и тома. Порты E2E можно задать отдельно через `E2E_WMS_PORT`, `E2E_REGISTRY_PORT`, `E2E_CONSUMER_PORT`, `E2E_CASSANDRA_PORT`, `E2E_KAFKA_PORT`, `E2E_PROMETHEUS_PORT`, `E2E_GRAFANA_PORT`. Отчёт и просмотр используют Node.js 24+ и закреплённый Allure CLI.

| Прогон | Что показать |
|---|---|
| `TestBlock14` | Первый `201` на пустом стенде, остаток в Cassandra, сохранённый offset, полный цикл и резерв одного заказа. |
| `TestRecovery` | Потерянный ответ batch и падение до commit. В Allure есть позиции `k → k → k+1` и остаток 50 перед commit. |
| `TestBlock57` | Три проекции и списки SKU и зон на `QUORUM`, повтор частичной записи, порядок событий, отгрузка `-5` в DLQ и успешная обработка следующей записи. |
| `TestBlock8` | RF=3 и три `UN`, запись и чтение 150 при выключенном узле, сравнение `ONE`, `QUORUM` и `ALL`. |
| `TestBlock9` | Метрики для 10 событий восьми типов. Ещё 10 событий поднимают lag и алерт при остановке consumer. После старта остаток `80/20` и lag 0. `/health` возвращает `503` при отказе Kafka или потере кворума Cassandra. |
| `TestBlock10` | `BACKWARD` в Registry, проверка совместимости V2 с V1 и `null → SUP-001 → null` в журнале одного SKU. |

Для ручного прогона создать свежий склад или использовать уникальные ID. Остановить обычный стенд можно через `docker compose down`, Kafka и Cassandra сохраняют данные в томах.

## Использование генеративных моделей

Codex использовался для проектирования, реализации и тестов. Корректность проверяется unit-тестами и наблюдаемыми результатами E2E: HTTP-ответами, Kafka offsets, строками Cassandra, статусом узлов и метриками.
