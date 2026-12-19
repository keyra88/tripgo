export PATH := $(CURDIR)/bin:$(PATH)

DATABASE_URL ?= $(shell grep DATABASE_URL .env 2>/dev/null | cut -d '=' -f2-)
export DATABASE_URL

.PHONY: generate generate-proto migrate migrate-down run test test-integration lint docker-build

generate: generate-proto
	mkdir -p bin api
	go build -o ./bin/mockgen go.uber.org/mock/mockgen
	go tool oapi-codegen \
		-generate types,chi-server \
		-package api \
		-o api/api.gen.go \
		contracts/openapi/trip-service.openapi.yaml
	go generate ./...

generate-proto:
	mkdir -p bin internal/generated
	go build -o ./bin/protoc-gen-go google.golang.org/protobuf/cmd/protoc-gen-go
	go build -o ./bin/protoc-gen-go-grpc google.golang.org/grpc/cmd/protoc-gen-go-grpc
	protoc -I contracts/proto \
		--go_out=internal/generated --go_opt=paths=source_relative \
		--go_opt=Mpush/v1/push.proto=github.com/keyra88/tripgo/internal/generated/push/v1 \
		--go-grpc_out=internal/generated --go-grpc_opt=paths=source_relative \
		--go-grpc_opt=Mpush/v1/push.proto=github.com/keyra88/tripgo/internal/generated/push/v1 \
		contracts/proto/trip/v1/trip_service.proto contracts/proto/push/v1/push.proto

migrate:
	@test -n "$$DATABASE_URL" || { echo "DATABASE_URL is required"; exit 1; }
	go tool goose -dir migrations postgres "$(DATABASE_URL)" up

migrate-down:
	@test -n "$$DATABASE_URL" || { echo "DATABASE_URL is required"; exit 1; }
	go tool goose -dir migrations postgres "$(DATABASE_URL)" down

run:
	go run ./cmd/trip-service

test:
	go test -v -race -p 1 -tags=integration -coverprofile=coverage.out -coverpkg=./internal/domain/...,./internal/usecase/... ./...
	@go tool cover -func=coverage.out

test-integration:
	go test -v -race -p 1 -tags=integration ./internal/gateway/push ./internal/repository/trip/... ./internal/worker/positions ./internal/worker/outbox ./tests/...

lint:
	golangci-lint run

docker-build:
	docker build -f deploy/Dockerfile -t tripgo-service:local .
