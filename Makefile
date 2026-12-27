BIN      := bin/kafka-phoenix-ext
IMAGE    ?= ghcr.io/fiztoz/kafka-phoenix-ext
TAG      ?= dev

.PHONY: build run test vet fmt lint docker clean

build:
	CGO_ENABLED=0 go build -trimpath -ldflags="-s -w -X main.version=$(TAG)" -o $(BIN) ./cmd/kafka-phoenix-ext

run:
	CGO_ENABLED=0 go run ./cmd/kafka-phoenix-ext

test:
	CGO_ENABLED=0 go test ./...

vet:
	go vet ./...

fmt:
	gofmt -w .

lint: vet
	@if command -v golangci-lint >/dev/null 2>&1; then \
		golangci-lint run ./...; \
	else \
		echo "golangci-lint not installed; go vet passed"; \
	fi

docker:
	docker build --build-arg VERSION=$(TAG) -t $(IMAGE):$(TAG) .

clean:
	rm -rf bin