FROM golang:1.26 AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /out/apiserver ./cmd/apiserver && \
    CGO_ENABLED=0 go build -o /out/worker ./cmd/worker

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && \
    rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=builder /out/apiserver /app/apiserver
COPY --from=builder /out/worker /app/worker
EXPOSE 59937
USER 65532:65532
ENTRYPOINT ["/app/apiserver"]
