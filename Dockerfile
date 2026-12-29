FROM golang:1.24-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/hydra ./cmd/hydra

FROM alpine:3.21
RUN apk add --no-cache ca-certificates tzdata
COPY --from=builder /out/hydra /usr/local/bin/hydra
VOLUME ["/data"]
EXPOSE 7337
ENTRYPOINT ["hydra"]
CMD ["hub", "--foreground", "--no-worker", "--addr", "0.0.0.0:7337", "--db", "/data/hydra.db", "--log-file", "-"]
