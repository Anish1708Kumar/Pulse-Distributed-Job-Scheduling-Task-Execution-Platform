# Build Stage
FROM golang:1.27-alpine AS builder

WORKDIR /app

RUN apk add --no-cache git ca-certificates tzdata

COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-w -s" -o /bin/pulse-api ./cmd/api
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-w -s" -o /bin/pulse-scheduler ./cmd/scheduler
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-w -s" -o /bin/pulse-worker ./cmd/worker

# Runtime Stage
FROM alpine:3.20

RUN apk add --no-cache ca-certificates tzdata curl

WORKDIR /app

COPY --from=builder /bin/pulse-api /usr/local/bin/pulse-api
COPY --from=builder /bin/pulse-scheduler /usr/local/bin/pulse-scheduler
COPY --from=builder /bin/pulse-worker /usr/local/bin/pulse-worker
COPY migrations ./migrations

EXPOSE 8080 8081 8082 9090

ENTRYPOINT ["pulse-api"]
