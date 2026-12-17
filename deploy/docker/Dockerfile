# One Dockerfile builds every component of the pipeline. All binaries are
# compiled once in the "build" stage; each image then takes just one of them:
#
#   docker build -f deploy/docker/Dockerfile --build-arg COMPONENT=broker --target runtime  -t gpu-telemetry/broker .
#   docker build -f deploy/docker/Dockerfile --build-arg COMPONENT=streamer --target streamer -t gpu-telemetry/streamer .
#
# COMPONENT is a directory name under cmd/. The streamer target also carries
# the recording (the CSV is 1.1 MB, over the 1 MiB limit of a ConfigMap).
# "make docker-build" builds them all. See docs/deployment.md.

ARG GO_VERSION=1.27.5

FROM golang:${GO_VERSION} AS build
WORKDIR /src
# Dependencies first, so that a change to the code does not download them again.
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=dev
ARG COMMIT=none
# Static binaries (no C library), so that the runtime image needs nothing else.
# This stage is the same for every component, so docker builds it once and the
# other five builds reuse its layers.
RUN for c in $(ls cmd); do \
      CGO_ENABLED=0 go build -trimpath \
        -ldflags "-s -w -X gputelemetry/internal/version.Version=${VERSION} -X gputelemetry/internal/version.Commit=${COMMIT}" \
        -o /out/$c ./cmd/$c || exit 1; \
    done

# A minimal image with no shell or package manager, running as user 65532.
FROM gcr.io/distroless/static:nonroot AS runtime
ARG COMPONENT
COPY --from=build /out/${COMPONENT} /app
USER 65532:65532
ENTRYPOINT ["/app"]

FROM runtime AS streamer
COPY data/dcgm_metrics_20250718_134233.csv /data/recording.csv
