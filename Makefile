.DEFAULT_GOAL := help

GO_SOURCES := $(shell find . -type f -name '*.go' -not -path './.git/*' -not -path './gen/*' -not -path './bin/*')

.PHONY: help fmt fmt-check mod-check vet test race build check run-gateway run-worker

help: ## 显示可用 Make 目标说明
	@awk 'BEGIN {FS = ":.*## "} /^[a-zA-Z0-9_-]+:.*## / {printf "  %-14s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

fmt: ## 使用 gofmt 格式化手写 Go 源码（排除 gen/ 与 bin/）
	@if [ -n "$(GO_SOURCES)" ]; then gofmt -w $(GO_SOURCES); fi

fmt-check: ## 检查 Go 源码格式，不修改文件，存在未格式化文件或 gofmt 失败时返回非零
	@set -eu; \
	if [ -n "$(GO_SOURCES)" ]; then \
		unformatted=$$(gofmt -l $(GO_SOURCES)) || exit $$?; \
		if [ -n "$$unformatted" ]; then \
			echo "Unformatted Go files:"; \
			echo "$$unformatted"; \
			exit 1; \
		fi; \
	fi

mod-check: ## 检查 go.mod / go.sum 依赖一致性（不修改文件）
	go mod tidy -diff

vet: ## 运行 go vet 静态分析
	go vet ./...

test: ## 运行全部单元测试与真实双进程集成测试
	go test ./...

race: ## 启用竞态检测运行全部测试
	go test -race ./...

build: ## 编译 gateway 与 worker 可执行文件到 bin/
	mkdir -p bin
	go build -o bin/gateway ./cmd/gateway
	go build -o bin/worker ./cmd/worker

check: fmt-check mod-check vet test race build ## 依次执行格式、依赖、vet、测试、竞态检测与构建

run-gateway: ## 启动 Gateway 进程
	go run ./cmd/gateway

run-worker: ## 启动 Worker 进程
	go run ./cmd/worker
