FROM golang:1.22-alpine AS builder
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN go build -o node ./cmd/node
RUN go build -o client ./cmd/client

FROM alpine:latest
WORKDIR /app
COPY --from=builder /app/node .
COPY --from=builder /app/client .
