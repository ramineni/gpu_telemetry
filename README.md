# Elastic GPU Telemetry Pipeline

Work in progress. See [design.md](design.md) for the architecture and [docs/message-queue.md](docs/message-queue.md) for the queue design.

```
make help      # list targets
make test      # unit tests (race detector)
make coverage  # coverage report
```

## Run it on a local cluster

```
brew install colima kind kubectl helm && colima start --cpu 4 --memory 6   # once
make kind-up      # three-node kind cluster
make deploy       # build the images, load them, install the Helm chart, wait until ready
kubectl port-forward svc/telemetry-gateway 8080:80   # then: curl 'localhost:8080/api/v1/gpus?limit=3'
```

What is installed, the start-up order, database users, security settings and what was measured: [docs/deployment.md](docs/deployment.md).

## API

```
make openapi                                      # regenerate api/openapi.yaml
GATEWAY_DATABASE_URL=postgres://... bin/gateway   # REST API on :8080, admin on :9100
curl 'localhost:8080/api/v1/gpus?limit=5'
```

Routes, paging, errors and settings: [docs/api.md](docs/api.md). The OpenAPI document is [api/openapi.yaml](api/openapi.yaml).

## Message queue broker

```
make build                      # binaries in bin/
make proto                      # regenerate gRPC code (no protoc needed)
bin/broker -data-dir ./data -grpc-addr :9000 -admin-addr :9100
```

Every flag can also be set with an environment variable, for example `MQ_BROKER_DATA_DIR`; `bin/broker -h` lists them all. The admin address serves `/healthz`, `/readyz` and `/metrics`. See [docs/message-queue.md](docs/message-queue.md) and [docs/message-queue-leasing.md](docs/message-queue-leasing.md) for the design. The client library that streamers and collectors use is described in [internal/mq/client/README.md](internal/mq/client/README.md).
