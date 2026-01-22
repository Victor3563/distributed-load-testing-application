# Distributed Load Testing Application

Минимальный мониторинговый стек для сбора и визуализации результатов нагрузочного тестирования:
- `collector` принимает gRPC батчи результатов и экспортирует Prometheus-метрики
- `smoke-generator` генерирует тестовый трафик, чтобы дашборд сразу показывал данные
- `prometheus` скрапит метрики
- `grafana` поднимает datasource и dashboard через provisioning

## Структура

- `docker-compose.yml` - запуск всего стека одной командой
- `Dockerfile` - multi-stage сборка `collector` и `smoke-generator`
- `prometheus/prometheus.yml` - scrape-конфиг Prometheus
- `grafana/provisioning/` - provisioning datasource + dashboards
- `user_interface/cmd/collector` - gRPC collector + `/metrics`
- `user_interface/cmd/smoke-generator` - встроенный генератор smoke-метрик

## Быстрый старт

```bash
docker compose up -d --build
```

После запуска:
- Grafana: [http://localhost:3000](http://localhost:3000) (`admin` / `admin`)
- Prometheus: [http://localhost:9091](http://localhost:9091)
- Collector metrics: [http://localhost:9090/metrics](http://localhost:9090/metrics)
- Collector gRPC (host): `localhost:50052`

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

Переменные окружения в `docker-compose.yml`:
- `COLLECTOR_ADDR` - адрес collector gRPC (`collector:50051`)
- `SMOKE_TEST_ID` - test_id для synthetic трафика
- `SMOKE_BATCH_SIZE` - размер одного батча
- `SMOKE_INTERVAL` - интервал между батчами
- `SMOKE_REQUEST_TIMEOUT` - timeout запроса ReportBatch

## Полезные команды

```bash
# Логи всех сервисов
docker compose logs -f

# Логи только генератора
docker compose logs -f smoke-generator

# Остановить и удалить контейнеры
docker compose down
```

## Примечания

- Для локальной разработки Grafana и Prometheus используют named volumes (`grafana-data`, `prometheus-data`) для persistence.
- Каталог `data/reports` содержит runtime-артефакты и исключен из git.
