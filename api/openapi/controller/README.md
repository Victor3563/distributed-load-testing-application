# Генерация OpenAPI для контроллера

Исходная спецификация:
- `schemes/api/controller.yaml`

Сгенерированные артефакты:
- `gen/openapi/controller/load_configuration.gen.go`

Повторная генерация:

```bash
go run github.com/oapi-codegen/oapi-codegen/v2/cmd/oapi-codegen@v2.6.0 \
  -generate types,std-http,spec \
  -package controllerapi \
  -o gen/openapi/controller/load_configuration.gen.go \
  schemes/api/controller.yaml
```
