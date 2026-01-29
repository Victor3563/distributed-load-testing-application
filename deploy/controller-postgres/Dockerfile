FROM golang:1.24-alpine AS build

RUN go install -tags 'postgres' github.com/golang-migrate/migrate/v4/cmd/migrate@latest

FROM alpine:3.21

RUN apk add --no-cache ca-certificates

COPY --from=build /go/bin/migrate /usr/local/bin/migrate
COPY deploy/controller-postgres/run-migrations.sh /usr/local/bin/run-migrations

RUN chmod +x /usr/local/bin/run-migrations

ENTRYPOINT ["/usr/local/bin/run-migrations"]
