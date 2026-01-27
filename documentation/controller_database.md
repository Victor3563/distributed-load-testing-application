# База данных контроллера

## Зачем нужна эта схема

PostgreSQL контроллера хранит долговечные данные оркестрации, которые должны переживать перезапуск процессов:
- неизменяемый снимок переданной конфигурации нагрузки
- нормализованная структура задач и HTTP-методов
- представление контроллера об участвующих узлах
- история heartbeat
- история переходов состояний узлов
- агрегированные результаты прогона и результаты по каждому узлу

Каталог `db/` намеренно остаётся в корне репозитория. В этом проекте на верхнем уровне уже лежат инфраструктурные и контрактные каталоги (`deploy/`, `schemes/`, `api/`, `gen/`, `documentation/`), поэтому корневой путь `db/migrations/` согласованнее, чем `internal/db/`: миграции — это операционные артефакты, а не приватные Go-пакеты.

## Обзор таблиц

### `controller_runs`
- Одна строка на каждый созданный прогон.
- Хранит исходный JSON полезной нагрузки, хэш конфигурации, временные метки жизненного цикла и агрегированную сводку результата.

### `controller_run_tasks`
- Одна строка на каждую задачу внутри прогона.
- Сохраняет порядок задач, чтобы исходную конфигурацию можно было восстановить однозначно.

### `controller_run_methods`
- Одна строка на каждый вариант HTTP-метода внутри задачи.
- Хранит HTTP-метод, тело запроса и полный JSON профиля нагрузки.

### `controller_run_method_query_parameters`
- Упорядоченные query-параметры для метода.

### `controller_run_method_headers`
- Упорядоченные заголовки для метода.

### `controller_nodes`
- Устойчивый реестр известных контроллеру нагрузочных узлов.
- Держит последнее известное состояние heartbeat для быстрого доступа.

### `controller_node_heartbeats`
- Только добавление: история heartbeat для каждого узла.
- Нужна для наблюдаемости и разбора инцидентов.

### `controller_run_participants`
- Назначение узла на конкретный прогон.
- Хранит, включён ли узел, текущее состояние, версию назначения, номер попытки и последнюю известную ошибку.

### `controller_run_state_history`
- Только добавление: журнал смены состояний участника прогона.
- Сохраняет `from_state -> to_state`, причину, источник и структурированные детали.

### `controller_run_results`
- Итоговый агрегат по всему прогону.

### `controller_node_run_results`
- Итог по каждому участвующему узлу в прогоне.

## Основные сценарии записи

### Загрузка конфигурации
1. Вставка в `controller_runs`.
2. Вставка в `controller_run_tasks`.
3. Вставка в `controller_run_methods`.
4. Вставка заголовков и query-параметров методов.

### Heartbeat
1. Upsert в `controller_nodes`.
2. Вставка записи только добавлением в `controller_node_heartbeats`.

### Обновление состояния узла
1. Upsert в `controller_nodes`.
2. Upsert в `controller_run_participants`.
3. Вставка записи только добавлением в `controller_run_state_history`.

### Завершение прогона
1. Upsert в `controller_run_results`.
2. Обновление полей сводки в `controller_runs`.
3. Upsert в `controller_node_run_results`.

## Нормализация / 3НФ

Схема намеренно приведена примерно к третьей нормальной форме (3НФ):
- снимок полезной нагрузки прогона хранится один раз в `controller_runs`, разложенная структура задач/методов — в дочерних таблицах
- повторяющиеся группы (заголовки, query-параметры) вынесены в отдельные отношения
- идентичность узла отделена от участия в прогоне, метаданные узла не дублируются в каждой строке прогона
- история состояний только добавляется и отделена от текущей проекции участника, что уменьшает аномалии обновления
- итоговые результаты отделены от таблиц состояний и истории, так как описывают другой набор фактов

Часть колонок намеренно остаётся JSONB:
- `original_payload` сохраняет точный вид переданного запроса
- `load_profile`, `metadata`, `details`, `summary`, `artifacts` дают расширяемость без смены схемы при каждой мелкой правке протокола

Это практичный компромисс между строгой нормализацией и эволюционирующими метаданными оркестрации.

## ER-диаграмма

```mermaid
erDiagram
    controller_runs ||--o{ controller_run_tasks : содержит
    controller_run_tasks ||--o{ controller_run_methods : содержит
    controller_run_methods ||--o{ controller_run_method_query_parameters : параметры
    controller_run_methods ||--o{ controller_run_method_headers : заголовки

    controller_nodes ||--o{ controller_node_heartbeats : heartbeat
    controller_runs ||--o{ controller_run_participants : участники
    controller_nodes ||--o{ controller_run_participants : участвует

    controller_run_participants ||--o{ controller_run_state_history : история
    controller_runs ||--o{ controller_run_state_history : прогон
    controller_nodes ||--o{ controller_run_state_history : узел

    controller_runs ||--|| controller_run_results : итог
    controller_run_participants ||--|| controller_node_run_results : узел_итог
    controller_runs ||--o{ controller_node_run_results : по_узлам
    controller_nodes ||--o{ controller_node_run_results : узел_данные
```

## Go-пакеты, работающие с БД

- `internal/controller/storage/postgres`
- `internal/controller/service`
- `internal/controller/httpapi`
- `cmd/controller`
