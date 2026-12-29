# syntax=docker/dockerfile:1

FROM golang:1.26-alpine AS builder
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY cmd/ ./cmd/
COPY pkg/ ./pkg/
COPY internal/ ./internal/

RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/coordinator ./cmd/coordinator && \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/agent ./cmd/agent

FROM alpine:3.21
RUN apk add --no-cache ca-certificates tzdata && adduser -D -H appuser
WORKDIR /app

COPY --from=builder /out/coordinator /usr/local/bin/coordinator
COPY --from=builder /out/agent /usr/local/bin/agent
COPY configs/ ./configs/

USER appuser
EXPOSE 9000 8080
ENTRYPOINT ["coordinator"]
