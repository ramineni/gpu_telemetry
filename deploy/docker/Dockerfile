# One Dockerfile builds every component of the pipeline. All binaries are
# compiled once in the "build" stage; each image then takes just one of them:
#
#   docker build -f deploy/docker/Dockerfile --build-arg COMPONENT=broker -t gpu-telemetry/broker .
#   docker build -f deploy/docker/Dockerfile --build-arg COMPONENT=streamer --target streamer -t gpu-telemetry/streamer .
#
# COMPONENT is a directory name under cmd/. Without --target the image is the
# plain one (the last stage below); the streamer target also carries the
# recording (the CSV is 1.1 MB, over the 1 MiB limit of a ConfigMap).
# "make docker-build" builds them all. See docs/deployment.md.
#
# The base images are pinned by digest, so that a build today and a build in a
# year start from the same bytes. To take security updates, pull the new
# images and replace the digests (docker image inspect <image> shows them).

ARG GO_VERSION=1.27.5

FROM golang:${GO_VERSION}@sha256:69a66737734b5ce5a8fd0d5f4a6f2cfa052d4c5771d9617947b0603680551deb AS build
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
FROM gcr.io/distroless/static:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5 AS runtime
ARG COMPONENT
COPY --from=build /out/${COMPONENT} /app
USER 65532:65532
ENTRYPOINT ["/app"]

FROM runtime AS streamer
COPY data/dcgm_metrics_20250718_134233.csv /data/recording.csv

# The last stage is what "docker build" makes without --target. It is the plain
# image, not the streamer's, which would be a broken image for every other
# component.
FROM runtime
