package api

import (
	"net/http"
	"strconv"
)

// DefaultMaxRequests is how many requests the gateway works on at once. The
// database pool is smaller (10 connections by default), so the extra ones wait
// for a connection, for at most the query timeout; beyond that they are
// refused. Each request in progress can hold up to a few megabytes of rows and
// JSON, and a slow client holds them for up to the write timeout, so without a
// limit a burst of slow clients could use all of the pod's memory.
const DefaultMaxRequests = 32

// limit lets at most maxRequests requests through to next at once, and answers the
// others at once with 503 and Retry-After, without queueing them: a queue of
// waiting requests is memory too. The refusal is not counted as a database
// failure, because the database is fine; gateway_requests_shed_total counts it.
func (m *Metrics) limit(maxRequests int, next http.Handler) http.Handler {
	slots := make(chan struct{}, maxRequests)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
			next.ServeHTTP(w, r)
		default:
			m.shedRequest()
			const retryAfterSeconds = 1
			w.Header().Set("Retry-After", strconv.Itoa(retryAfterSeconds))
			w.Header().Set("Content-Type", "application/problem+json")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"title":"Service Unavailable","status":503,"detail":"the gateway is busy, try again shortly"}` + "\n"))
		}
	})
}
