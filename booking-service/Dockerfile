FROM golang:alpine AS builder

WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 GOOS=linux go build -o booking-service .

FROM alpine:latest

WORKDIR /app

COPY --from=builder /app/booking-service .
COPY migrations ./migrations

EXPOSE 8080

CMD ["./booking-service"]
