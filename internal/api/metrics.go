package api

import (
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Metrics counts the API's requests. A nil *Metrics is valid and records
// nothing.
type Metrics struct {
	requests *prometheus.CounterVec
	duration *prometheus.HistogramVec
	shed     prometheus.Counter
}

// NewMetrics registers the gateway metrics with reg. Requests are labelled by
// route pattern ("GET /api/v1/gpus"), never by the path they came with, so a
// scan of made-up URLs cannot create endless label values.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_requests_total", Help: "API requests, by route and status code.",
		}, []string{"route", "code"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "gateway_request_duration_seconds", Help: "Time to answer an API request, by route.",
			Buckets: prometheus.ExponentialBuckets(0.001, 4, 8),
		}, []string{"route"}),
		shed: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "gateway_requests_shed_total", Help: "Requests refused at once with 503 because the gateway was already working on its limit of requests. Any increase means clients are too many or too slow for the gateway.",
		}),
	}
	reg.MustRegister(m.requests, m.duration, m.shed)
	return m
}

func (m *Metrics) shedRequest() {
	if m != nil {
		m.shed.Inc()
	}
}

// unmatchedRoute labels requests that no route took, such as a wrong path.
const unmatchedRoute = "unmatched"

// instrument wraps next to count and time each request and log it at debug
// level. Failures are logged where they happen, with their cause; a line per
// request at a higher level would be noise on a busy API.
func (m *Metrics) instrument(log *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		// ServeMux fills in r.Pattern once it has chosen a route.
		route := r.Pattern
		if route == "" {
			route = unmatchedRoute
		}
		elapsed := time.Since(start)
		if m != nil {
			m.requests.WithLabelValues(route, strconv.Itoa(rec.status)).Inc()
			m.duration.WithLabelValues(route).Observe(elapsed.Seconds())
		}
		log.Debug("request answered", "route", route, "status", rec.status, "duration", elapsed)
	})
}

// statusRecorder remembers the status code a handler wrote.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (s *statusRecorder) WriteHeader(code int) {
	s.status = code
	s.ResponseWriter.WriteHeader(code)
}

// Unwrap lets http.ResponseController reach the real writer.
func (s *statusRecorder) Unwrap() http.ResponseWriter { return s.ResponseWriter }
