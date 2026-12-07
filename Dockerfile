FROM golang:1.24-alpine AS builder
WORKDIR /src
COPY go.mod ./
COPY workload/ ./workload/
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/stateful-agent ./workload

FROM alpine:3.21
RUN mkdir -p /data
COPY --from=builder /out/stateful-agent /usr/local/bin/stateful-agent
EXPOSE 80
ENTRYPOINT ["/usr/local/bin/stateful-agent"]