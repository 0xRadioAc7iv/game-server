# ---- Build Stage ----
FROM golang:1.25.6-alpine AS builder

WORKDIR /app

COPY go.mod ./
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -ldflags="-s -w" -trimpath -o server

# ---- Runtime Stage ----
FROM gcr.io/distroless/base-debian12

WORKDIR /app
COPY --from=builder /app/server .

USER nonroot:nonroot

EXPOSE 3000/udp

ENTRYPOINT ["./server"]