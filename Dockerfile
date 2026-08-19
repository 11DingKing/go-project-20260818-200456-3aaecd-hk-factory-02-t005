FROM golang:1.26 AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /out/apiserver ./cmd/apiserver && \
    CGO_ENABLED=0 go build -o /out/worker ./cmd/worker

FROM gcr.io/distroless/static-debian12:nonroot
WORKDIR /app
COPY --from=builder /out/apiserver /app/apiserver
COPY --from=builder /out/worker /app/worker
EXPOSE 59937
USER nonroot:nonroot
ENTRYPOINT ["/app/apiserver"]
