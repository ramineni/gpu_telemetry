# Elastic GPU Telemetry Pipeline

Work in progress. See [design.md](design.md) for the architecture and [docs/message-queue.md](docs/message-queue.md) for the queue design.

```
make help      # list targets
make test      # unit tests (race detector)
make coverage  # coverage report
```

## Message queue broker

```
make build                      # binaries in bin/
make proto                      # regenerate gRPC code (no protoc needed)
bin/broker -data-dir ./data -grpc-addr :9000 -admin-addr :9100
```

Every flag can also be set with an environment variable, for example `MQ_BROKER_DATA_DIR`; `bin/broker -h` lists them all. The admin address serves `/healthz`, `/readyz` and `/metrics`. See [docs/message-queue.md](docs/message-queue.md) and [docs/message-queue-leasing.md](docs/message-queue-leasing.md) for the design. The client library that streamers and collectors use is described in [internal/mq/client/README.md](internal/mq/client/README.md).
