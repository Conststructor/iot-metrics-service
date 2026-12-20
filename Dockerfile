# syntax=docker/dockerfile:1.6
# ---------------------------------------------------------------------------
# Multi-stage build: итоговый образ < 30 МБ (статический бинарник + alpine)
# ---------------------------------------------------------------------------

# --- Stage 1: сборка ---
FROM golang:1.22-alpine AS builder

WORKDIR /build

# Кэшируем зависимости отдельным слоем
COPY go.mod go.sum* ./
RUN go mod download || true

COPY . .

# Статическая компиляция: CGO off -> бинарник без зависимостей от libc
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -trimpath -ldflags="-s -w" -o /build/iot-metrics-service .

# --- Stage 2: рантайм ---
FROM alpine:3.19

RUN apk add --no-cache ca-certificates wget && \
    addgroup -S app && adduser -S app -G app

WORKDIR /app
COPY --from=builder /build/iot-metrics-service .

USER app
EXPOSE 8080

HEALTHCHECK --interval=15s --timeout=3s --start-period=5s --retries=3 \
    CMD wget -qO- http://localhost:8080/healthz || exit 1

ENTRYPOINT ["./iot-metrics-service"]