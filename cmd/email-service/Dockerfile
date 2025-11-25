FROM golang:1.25-alpine AS builder

WORKDIR /app
COPY go.mod go.sum ./
RUN go env -w GOPROXY=https://mirrors.aliyun.com/goproxy,direct
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o email-service ./cmd/email-service

FROM alpine:latest
RUN apk --no-cache add ca-certificates tzdata
WORKDIR /root/
COPY --from=builder /app/email-service .
COPY --from=builder /app/gen ./gen
EXPOSE 8082
CMD ["./email-service"]