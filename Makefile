BINARY_NAME ?= kube-image-watch
BIN_DIR ?= bin
PKG := github.com/dynamia-ai/kube-image-watch/internal/version

VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo "dev")
COMMIT ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo "unknown")
BUILD_TIME ?= $(shell date -u +"%Y-%m-%dT%H:%M:%SZ")

LDFLAGS := -s -w \
	-X $(PKG).Version=$(VERSION) \
	-X $(PKG).Commit=$(COMMIT) \
	-X $(PKG).BuildTime=$(BUILD_TIME)

.PHONY: all build test lint helm-lint fmt clean validate

all: lint helm-lint test build

build:
	@mkdir -p $(BIN_DIR)
	CGO_ENABLED=0 go build -trimpath -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/$(BINARY_NAME) ./cmd/kube-image-watch

test:
	go test -race ./...

lint:
	golangci-lint run ./...

helm-lint:
	helm lint charts/kube-image-watch

fmt:
	golangci-lint fmt ./...

validate: build
	./$(BIN_DIR)/$(BINARY_NAME) validate --config configs/example.yaml --skip-notifier

clean:
	rm -rf $(BIN_DIR)
