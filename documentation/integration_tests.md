# Интеграционные тесты

## Что это

В проекте есть два уровня тестов:
- обычные unit/functional тесты, которые запускаются без дополнительных зависимостей
- интеграционные тесты для `internal/controller/storage/postgres`, которые поднимают реальный PostgreSQL в Docker через `testcontainers-go`

## Требования

Для запуска интеграционных тестов должны быть доступны:
- локальный Docker daemon
- доступ к скачиванию контейнерных образов при первом запуске

## Запуск обычных тестов

```bash
go test ./cmd/... ./internal/... ./gen/...
```

## Запуск интеграционных тестов

Интеграционные тесты помечены build tag `integration`, поэтому запускаются отдельно:

```bash
go test -tags=integration ./internal/controller/storage/postgres
```

## Что проверяют интеграционные тесты

- создание прогона через `CreateRun`
- чтение прогонов через `GetRun` и `ListRuns`
- запись heartbeat через `RegisterNodeHeartbeat`
- запись текущего состояния участника и истории переходов через `UpsertParticipantState`
- сохранение итогов прогона и результатов по узлам через `SaveRunResult`

## Что происходит во время запуска

1. Тест поднимает временный контейнер `postgres:17-alpine`.
2. На контейнер накатывается схема из `db/migrations/controller/000001_controller_schema.up.sql`.
3. Выполняются реальные SQL-операции через `internal/controller/storage/postgres.Repository`.
4. После завершения контейнер автоматически удаляется.

## Полезно знать

- Первый запуск может быть медленнее из-за скачивания образа PostgreSQL.
- Эти тесты не используют локальную БД из `docker-compose`.
- Предупреждение IDE о файле `repository_integration_test.go` связано с build tag `integration` и не является ошибкой.
