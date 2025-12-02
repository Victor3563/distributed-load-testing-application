FROM golang:1.24 AS build
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download
COPY . .


RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o /out/collector ./user_interface/cmd/collector

FROM gcr.io/distroless/base-debian12:nonroot
WORKDIR /
COPY --from=build /out/collector /collector
USER nonroot:nonroot

ENV GRPC_ADDR=:50051
ENV METRICS_ADDR=:9090
ENV REPORTS_DIR=/data/reports

EXPOSE 50051 9090
ENTRYPOINT ["/collector"]
