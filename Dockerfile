# syntax=docker/dockerfile:1

# 多阶段构建：默认构建 CGO_ENABLED=0 的 Mock/CPU 通用二进制，无需宿主 NVIDIA 驱动。
# 若后续需要容器内 NVML 支持，可在 linux && cgo 环境显式开启 CGO_ENABLED=1 构建。
FROM golang:1.26-bookworm AS builder

ENV GOTOOLCHAIN=auto
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY api/ api/
COPY gen/ gen/
COPY cmd/ cmd/
COPY internal/ internal/

RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/gateway ./cmd/gateway && \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/worker ./cmd/worker

FROM debian:bookworm-slim

RUN apt-get update && \
    apt-get install -y --no-install-recommends ca-certificates && \
    rm -rf /var/lib/apt/lists/* && \
    useradd --system --uid 10001 --no-create-home --shell /usr/sbin/nologin infergate

COPY --from=builder /out/gateway /usr/local/bin/gateway
COPY --from=builder /out/worker /usr/local/bin/worker

USER infergate
ENTRYPOINT ["/usr/local/bin/gateway"]
