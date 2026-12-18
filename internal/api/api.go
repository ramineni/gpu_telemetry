// Package api is the REST API of the telemetry pipeline: it lists GPUs and
// returns one GPU's readings in time order, straight from the telemetry
// database. The gateway binary (cmd/gateway) serves it.
//
// The API is described with Go types, and the OpenAPI document in
// api/openapi.yaml is generated from them (make openapi), so the two cannot
// drift apart. A test fails if the committed file is out of date. The routes,
// paging and error rules are written up in docs/api.md.
package api

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/danielgtaylor/huma/v2/adapters/humago"

	"gputelemetry/internal/store"
)

// TelemetryReader is what the API needs from the database. *store.TelemetryDB
// satisfies it.
type TelemetryReader interface {
	ListGPUs(ctx context.Context, after string, limit int) (store.GPUPage, error)
	ReadReadings(ctx context.Context, q store.ReadingsQuery) (store.ReadingsPage, error)
}

// Paging limits of both list endpoints, as seen by clients.
const (
	DefaultPageSize = 1000
	MaxPageSize     = store.MaxPageSize
)

// DefaultQueryTimeout is how long one request may wait for the database,
// including waiting for a free connection.
const DefaultQueryTimeout = 5 * time.Second

// Options configures the API.
type Options struct {
	// Reader is the database. It may be nil only to produce the OpenAPI
	// document, because no request is then served.
	Reader TelemetryReader
	// QueryTimeout bounds the database work of one request; default
	// DefaultQueryTimeout. A request that runs out of time gets 503.
	QueryTimeout time.Duration
	// MaxRequests is how many requests are worked on at once; the others get
	// 503 at once. Default DefaultMaxRequests.
	MaxRequests int
	Logger      *slog.Logger
	// Metrics may be nil.
	Metrics *Metrics
}

// API is the REST API. It is safe for concurrent use.
type API struct {
	reader  TelemetryReader
	timeout time.Duration
	log     *slog.Logger
	metrics *Metrics
	spec    *huma.OpenAPI
	handler http.Handler
}

// New builds the API.
func New(opts Options) *API {
	a := &API{reader: opts.Reader, timeout: opts.QueryTimeout, log: opts.Logger, metrics: opts.Metrics}
	if a.timeout <= 0 {
		a.timeout = DefaultQueryTimeout
	}
	if opts.MaxRequests <= 0 {
		opts.MaxRequests = DefaultMaxRequests
	}
	if a.log == nil {
		a.log = slog.New(slog.DiscardHandler)
	}
	reportBadInputAs400()

	mux := http.NewServeMux()
	cfg := huma.DefaultConfig("GPU Telemetry API", apiVersion)
	cfg.Info.Description = "Query the GPUs of the cluster and their telemetry readings. See docs/api.md."
	// The interactive documentation page loads scripts from a CDN, which a
	// cluster may not reach. The OpenAPI document itself is still served.
	cfg.DocsPath = ""
	cfg.SchemasPath = ""
	cfg.CreateHooks = nil // no $schema links in responses: the OpenAPI document describes them
	h := humago.New(mux, cfg)
	a.register(h)
	a.spec = h.OpenAPI()
	withoutResponse(a.spec, "422") // refused requests get 400 (see reportBadInputAs400)
	a.handler = a.metrics.limit(opts.MaxRequests, a.metrics.instrument(a.log, mux))
	return a
}

// apiVersion is the version of the API, not of the program. Change it when
// the routes or the shapes of responses change.
const apiVersion = "1.0.0"

// Handler serves the API and the OpenAPI document (/openapi.yaml, /openapi.json).
func (a *API) Handler() http.Handler { return a.handler }

// OpenAPIYAML returns the OpenAPI document, as written to api/openapi.yaml.
func (a *API) OpenAPIYAML() ([]byte, error) { return a.spec.YAML() }

// reportBadInputAs400 makes Huma answer 400 for requests it refuses (a time
// that does not parse, a limit out of range), as docs/api.md says. Huma's
// default is 422. NewError is a package variable, so this is process-wide,
// and is done once.
var reportBadInputAs400 = sync.OnceFunc(func() {
	original := huma.NewError
	huma.NewError = func(status int, msg string, errs ...error) huma.StatusError {
		if status == http.StatusUnprocessableEntity {
			status = http.StatusBadRequest
		}
		return original(status, msg, errs...)
	}
})

// withoutResponse removes a status code from the documented responses of every
// operation. Huma documents 422 for requests it refuses, and the API answers
// 400 instead, so the document would otherwise describe a response that never comes.
func withoutResponse(spec *huma.OpenAPI, code string) {
	for _, item := range spec.Paths {
		for _, op := range []*huma.Operation{item.Get, item.Put, item.Post, item.Delete, item.Patch} {
			if op != nil {
				delete(op.Responses, code)
			}
		}
	}
}

// databaseError turns a failure of the database into the response. A missing
// GPU is the caller's mistake (404). Everything else is a failure of the
// database or of the wait for it, which the caller can only retry later (503).
// Retrying is the only advice, so one status is enough, and the log has the cause.
func (a *API) databaseError(ctx context.Context, what string, err error) error {
	if errors.Is(err, store.ErrGPUNotFound) {
		return huma.Error404NotFound("no GPU with this uuid")
	}
	if ctx.Err() != nil && errors.Is(err, context.Canceled) {
		// The client went away; nobody reads the answer.
		return huma.Error503ServiceUnavailable("request cancelled")
	}
	a.log.Error("database request failed", "request", what, "error", err)
	return huma.Error503ServiceUnavailable("the telemetry database is not available, try again shortly")
}
