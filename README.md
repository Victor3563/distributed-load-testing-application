# Distributed Load Testing Application

Минимальный мониторинговый стек для сбора и визуализации результатов нагрузочного тестирования:
- `collector` принимает gRPC батчи результатов и экспортирует Prometheus-метрики
- `smoke-generator` генерирует тестовый трафик, чтобы дашборд сразу показывал данные
- `prometheus` скрапит метрики
- `grafana` поднимает datasource и dashboard через provisioning

## Структура

- `deploy/compose/docker-compose.yml` - основной compose для локального запуска мониторинга
- `deploy/compose/docker-compose.controller-db.yml` - compose для PostgreSQL контроллера и миграций
- `deploy/prometheus/prometheus.yml` - scrape-конфиг Prometheus
- `deploy/grafana/provisioning/` - provisioning datasource и dashboards
- `cmd/controller` - точка входа HTTP-контроллера
- `internal/controller` - слой хранения, бизнес-логика и HTTP API контроллера
- `schemes/api/load_configuration.yaml` - OpenAPI-спецификация загрузки конфигурации
- `gen/openapi/controller` - сгенерированные Go-типы и `net/http`-серверный контракт
- `db/migrations/controller` - SQL-миграции схемы контроллера
- `internal/grafana_mocks_service/Dockerfile` - multi-stage сборка `collector` и `smoke-generator`
- `internal/grafana_mocks_service/cmd/collector` - gRPC collector + `/metrics`
- `internal/grafana_mocks_service/cmd/smoke-generator` - встроенный генератор smoke-метрик
- `internal/grafana_mocks_service/internal/` - метрики, отчётность и логика collector

## Быстрый старт

```bash
HOST_UID=$(id -u) HOST_GID=$(id -g) docker compose -f deploy/compose/docker-compose.yml up -d --build
```

После запуска:
- Grafana: [http://localhost:3000](http://localhost:3000) (`admin` / `admin`)
- Prometheus: [http://localhost:9091](http://localhost:9091)
- Collector metrics: [http://localhost:9090/metrics](http://localhost:9090/metrics)
- Collector gRPC (host): `localhost:50052`
- Если не передать `HOST_UID` / `HOST_GID`, compose использует `1000:1000` по умолчанию для записи в `data/reports`

## PostgreSQL контроллера

Схема контроллера вынесена в SQL-миграции:
- `db/migrations/controller/000001_controller_schema.up.sql`
- `db/migrations/controller/000001_controller_schema.down.sql`

Для локального подъема PostgreSQL и автоматического применения миграций:

```bash
docker compose -f deploy/compose/docker-compose.controller-db.yml up --build
```

По умолчанию будут подняты:
- PostgreSQL на `localhost:5432`
- контейнер `controller-db-migrations`, который дождется готовности БД и применит все миграции
- для постоянного хранения данных БД используется именованный том `controller-postgres-data`

Параметры можно переопределить через переменные окружения:
- `CONTROLLER_DB_NAME`
- `CONTROLLER_DB_USER`
- `CONTROLLER_DB_PASSWORD`
- `CONTROLLER_DB_HOST_PORT`

## HTTP API контроллера

Сгенерированный контракт API лежит в `gen/openapi/controller/load_configuration.gen.go`.

Локальный запуск контроллера:

```bash
DATABASE_URL=postgres://controller:controller@localhost:5432/controller?sslmode=disable \
go run ./cmd/controller
```

По умолчанию:
- HTTP API: `http://localhost:8080`
- проверка работоспособности: `GET /healthz`
- спецификация OpenAPI в JSON: `GET /openapi.json`
- загрузка конфигурации нагрузки: `POST /api/v1/controller/load-configuration`

Документация по схеме БД и ER-диаграмма:
- `documentation/controller_database.md`
- `documentation/integration_tests.md` - как запускать обычные и интеграционные тесты

## Что проверить

1. Открой Grafana dashboard `Distributed Load Testing (Collector)`.
2. Убедись, что `Collector target status` и `Prometheus target status` = `UP`.
3. Проверь, что панели `RPS`, `Error RPS`, `p95 latency` не пустые.

Проверка через Prometheus API:

```bash
curl 'http://localhost:9091/api/v1/query?query=sum(shots_total)'
curl 'http://localhost:9091/api/v1/query?query=sum(shot_errors_total)'
curl 'http://localhost:9091/api/v1/query?query=histogram_quantile(0.95,sum by (le) (rate(shot_latency_seconds_bucket[1m])))'
```

## Конфигурация smoke-generator

Переменные окружения в `deploy/compose/docker-compose.yml`:
- `COLLECTOR_ADDR` - адрес collector gRPC (`collector:50051`)
- `SMOKE_TEST_ID` - test_id для synthetic трафика
- `SMOKE_BATCH_SIZE` - размер одного батча
- `SMOKE_INTERVAL` - интервал между батчами
- `SMOKE_REQUEST_TIMEOUT` - timeout запроса ReportBatch

## Полезные команды

```bash
# Логи всех сервисов
docker compose -f deploy/compose/docker-compose.yml logs -f

# Логи только генератора
docker compose -f deploy/compose/docker-compose.yml logs -f smoke-generator

# Остановить и удалить контейнеры
docker compose -f deploy/compose/docker-compose.yml down
```

## Примечания

- Для локальной разработки Grafana и Prometheus используют именованные тома (`grafana-data`, `prometheus-data`) для постоянного хранения данных.
- Каталог `data/reports` содержит runtime-артефакты и исключен из git.
