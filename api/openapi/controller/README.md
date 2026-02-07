# Генерация OpenAPI для контроллера

Исходная спецификация:
- `schemes/api/load_configuration.yaml`

Она описывает объединённый HTTP API контроллера:
- создание прогона из конфигурации нагрузки
- список прогонов
- детали прогона
- результаты прогона
- ручной старт прогона
- heartbeat и status callbacks от load nodes
Сгенерированные артефакты:
- `gen/openapi/controller/load_configuration.gen.go`

Повторная генерация:

```bash
go run github.com/oapi-codegen/oapi-codegen/v2/cmd/oapi-codegen@v2.6.0 \
  -generate types,std-http,spec \
  -package controllerapi \
  -o gen/openapi/controller/load_configuration.gen.go \
  schemes/api/load_configuration.yaml
```
