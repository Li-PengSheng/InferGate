.DEFAULT_GOAL := help

GO_SOURCES := $(shell find . -type f -name '*.go' -not -path './.git/*' -not -path './gen/*' -not -path './bin/*')
PROTO_BREAKING_AGAINST ?=

.PHONY: help fmt fmt-check proto-lint proto-gen proto-check proto-breaking mod-check vet test-fast test race race-fast build check run-gateway run-worker

help: ## 显示可用 Make 目标说明
	@awk 'BEGIN {FS = ":.*## "} /^[a-zA-Z0-9_-]+:.*## / {printf "  %-16s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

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

proto-lint: ## 使用 Buf 检查 Protobuf 协议规范
	buf lint

proto-gen: ## 使用本地插件重新生成 gen/ 下的 Protobuf 与 gRPC Go 代码
	buf generate

proto-check: ## 在临时目录重新生成并与 gen/ 比对，检测修改、缺失或多余生成文件（不覆盖工作区）
	@set -eu; \
	if [ ! -d gen ]; then \
		echo "ERROR: gen/ directory does not exist; run 'make proto-gen' first."; \
		exit 1; \
	fi; \
	tmpdir=$$(mktemp -d "$${TMPDIR:-/tmp}/infergate-proto-check-XXXXXX"); \
	trap 'rm -rf "$$tmpdir"' EXIT; \
	buf generate --output "$$tmpdir"; \
	if ! diff -ru gen "$$tmpdir/gen"; then \
		echo "ERROR: gen/ is out of sync with api/proto; run 'make proto-gen' to update."; \
		exit 1; \
	fi

proto-breaking: ## 对比显式基线检查协议破坏性变更（例：PROTO_BREAKING_AGAINST='.git#branch=main'）
	@set -eu; \
	if [ -z "$(PROTO_BREAKING_AGAINST)" ]; then \
		echo "ERROR: PROTO_BREAKING_AGAINST is required (e.g. PROTO_BREAKING_AGAINST='.git#branch=main' or '.git#ref=<sha>')."; \
		echo "Hint: Initial proto baseline has no prior history; do not skip or fake breaking checks."; \
		exit 1; \
	fi; \
	buf breaking --against "$(PROTO_BREAKING_AGAINST)"

mod-check: ## 检查 go.mod / go.sum 依赖一致性（不修改文件）
	go mod tidy -diff

vet: ## 运行 go vet 静态分析
	go vet ./...

test-fast: ## 快速运行单元与契约测试（允许缓存，跳过多进程集成测试，用于日常开发内循环）
	go test ./cmd/... ./internal/... ./tests/proto/...

test: ## 运行全部单元测试、契约往返测试与真实双进程集成测试（禁用缓存）
	go test -count=1 ./...

race: ## 启用竞态检测运行全部测试（禁用缓存，默认完整基准）
	go test -race -count=1 ./...

race-fast: ## 启用竞态检测并设置 GORACE=atexit_sleep_ms=0 消除多进程测试退出等待（可选日常开发快速竞态回归）
	GORACE="atexit_sleep_ms=0" go test -race -count=1 ./...

build: ## 编译 gateway 与 worker 可执行文件到 bin/
	mkdir -p bin
	go build -o bin/gateway ./cmd/gateway
	go build -o bin/worker ./cmd/worker

check: fmt-check proto-lint proto-check mod-check vet test race build ## 依次执行格式、协议、依赖、vet、测试、竞态检测与构建

run-gateway: ## 启动 Gateway 进程
	go run ./cmd/gateway

run-worker: ## 启动 Worker 进程
	go run ./cmd/worker
