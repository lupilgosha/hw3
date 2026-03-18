FROM golang:alpine AS builder

WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 GOOS=linux go build -o flight-service .

FROM alpine:latest

WORKDIR /app

COPY --from=builder /app/flight-service .
COPY migrations ./migrations

EXPOSE 50051

CMD ["./flight-service"]
