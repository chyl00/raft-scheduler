FROM golang:1.26-alpine AS builder
WORKDIR /src
ENV GOPROXY=https://goproxy.cn,direct
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o /out/scheduler ./cmd/scheduler && \
    CGO_ENABLED=0 GOOS=linux go build -o /out/worker ./cmd/worker && \
    CGO_ENABLED=0 GOOS=linux go build -o /out/raftctl ./cmd/raftctl

FROM alpine:3.21
RUN apk add --no-cache ca-certificates tzdata
COPY --from=builder /out/scheduler /usr/local/bin/scheduler
COPY --from=builder /out/worker /usr/local/bin/worker
COPY --from=builder /out/raftctl /usr/local/bin/raftctl
ENTRYPOINT ["/usr/local/bin/scheduler"]
