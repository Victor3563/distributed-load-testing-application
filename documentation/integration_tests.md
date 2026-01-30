# Тесты: уровни и запуск

Документ описывает, какие тесты есть в репозитории, как они устроены по слоям и как их запускать.

## Что это

Условно выделяются такие уровни:

1. **Unit / component** — быстрые тесты без Docker: сервис, HTTP-handlers, middleware, парсинг YAML, HTTP-клиент CLI.
2. **Smoke по HTTP-роутеру** — те же пакеты, но запрос идёт через сгенерированный из OpenAPI `net/http`-mux (`HandlerWithOptions`), чтобы проверить маршруты, query/path и заголовки.
3. **E2E CLI → controller (без БД)** — вызовы `run` / `runs …` из `cmd/cli` против `httptest.Server` с реальным `httpapi.Handler` и router (имитация контроллера без PostgreSQL).
4. **Integration с Docker** — тесты с build tag `integration`: реальный PostgreSQL через `testcontainers-go`, иногда полный сценарий `user → CLI → controller`.

## Структура тестов по уровням

### Unit / component (без Docker)

| Файл | Назначение |
|------|------------|
| `internal/cli/config_test.go` | YAML, валидация, конвертация в контракт OpenAPI. |
| `internal/cli/client_test.go` | HTTP-клиент CLI к API контроллера (`httptest`). |
| `internal/controller/service/load_configuration_test.go` | Сервис создания прогона (`LoadConfiguration`). |
| `internal/controller/service/runs_test.go` | Сервис списка/деталей/результатов прогона. |
| `internal/controller/httpapi/handler_test.go` | Обработчики HTTP без mux (прямой вызов handler). |
| `internal/controller/httpapi/middleware_test.go` | `APIKeyMiddleware`, `LoggingMiddleware`. |
| `cmd/cli/main_test.go` | Парсер команд CLI и вывод для части сценариев (`httptest` как простой backend). |

### Smoke: сгенерированный router + middleware

| Файл | Назначение |
|------|------------|
| `internal/controller/httpapi/router_test.go` | Запросы через `gen/openapi/controller` router: пути, `limit`, `runId`, `X-Actor`, `X-API-Key`. |

### E2E: CLI → controller handler (без БД)

| Файл | Назначение |
|------|------------|
| `cmd/cli/main_e2e_test.go` | Цепочка `run` → `runs list` → `runs get` → `runs results` против `httpapi.Handler` + router + заглушка сервиса. |

### Integration: реальная БД и полный контур

| Файл | Назначение |
|------|------------|
| `internal/controller/storage/postgres/repository_integration_test.go` | SQL-слой: `CreateRun`, чтение прогонов, heartbeat, участники, `SaveRunResult`, `GetRunResults`. |
| `cmd/cli/full_flow_integration_test.go` | Полный сценарий **user → CLI → controller**: Postgres + `Repository` + `LoadConfigurationService` + HTTP handler + команды CLI. |

### Другие модули

| Файл | Назначение |
|------|------------|
| `internal/loadnode/worker_integration_test.go` | Интеграционные тесты воркера load node (не относятся к контроллеру/CLI). |

## Требования

Для запуска интеграционных тестов должны быть доступны:
- локальный Docker daemon
- доступ к скачиванию контейнерных образов при первом запуске

## Запуск обычных тестов

```bash
go test ./cmd/... ./internal/... ./gen/...
```

Точечно CLI и контроллер (unit + e2e без Docker):

```bash
go test ./internal/cli ./cmd/cli ./internal/controller/httpapi ./internal/controller/service
```

## Запуск интеграционных тестов

Интеграционные тесты помечены build tag `integration`, поэтому запускаются отдельно:

```bash
go test -tags=integration ./internal/controller/storage/postgres ./cmd/cli
```

Только репозиторий PostgreSQL:

```bash
go test -tags=integration ./internal/controller/storage/postgres
```

Только полный сценарий CLI + контроллер + БД:

```bash
go test -tags=integration ./cmd/cli -run TestFullUserCLIControllerFlowIntegration
```

## Что проверяют интеграционные тесты

- создание прогона через `CreateRun`
- чтение прогонов через `GetRun`, `GetRunDetails` и `ListRuns`
- запись heartbeat через `RegisterNodeHeartbeat`
- запись текущего состояния участника и истории переходов через `UpsertParticipantState`
- сохранение итогов прогона и результатов по узлам через `SaveRunResult`
- чтение агрегированных итогов через `GetRunResults`

## Что происходит во время запуска

1. Тест поднимает временный контейнер `postgres:17-alpine`.
2. На контейнер накатывается схема из `db/migrations/controller/000001_controller_schema.up.sql`.
3. Выполняются реальные SQL-операции через `internal/controller/storage/postgres.Repository`.
4. После завершения контейнер автоматически удаляется.

## Полезно знать

- Первый запуск может быть медленнее из-за скачивания образа PostgreSQL.
- Эти тесты не используют локальную БД из `docker-compose`.
- Предупреждение IDE о файле `repository_integration_test.go` связано с build tag `integration` и не является ошибкой.
