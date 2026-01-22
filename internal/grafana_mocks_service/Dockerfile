FROM golang:1.24 AS build
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download
COPY . .


RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o /out/collector ./internal/grafana_mocks_service/cmd/collector
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o /out/smoke-generator ./internal/grafana_mocks_service/cmd/smoke-generator

FROM gcr.io/distroless/base-debian12:nonroot AS collector
WORKDIR /
COPY --from=build /out/collector /collector
USER nonroot:nonroot

ENV GRPC_ADDR=:50051
ENV METRICS_ADDR=:9090
ENV REPORTS_DIR=/data/reports

EXPOSE 50051 9090
ENTRYPOINT ["/collector"]

FROM gcr.io/distroless/base-debian12:nonroot AS smoke-generator
WORKDIR /
COPY --from=build /out/smoke-generator /smoke-generator
USER nonroot:nonroot

ENV COLLECTOR_ADDR=collector:50051
ENV SMOKE_TEST_ID=smoke-demo
ENV SMOKE_BATCH_SIZE=12
ENV SMOKE_INTERVAL=2s
ENV SMOKE_REQUEST_TIMEOUT=5s

ENTRYPOINT ["/smoke-generator"]
