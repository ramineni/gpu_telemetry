package observability

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// GRPCMetrics counts and times gRPC calls.
type GRPCMetrics struct {
	requests *prometheus.CounterVec
	duration *prometheus.HistogramVec
}

// NewGRPCMetrics registers call metrics named <namespace>_grpc_* with reg.
func NewGRPCMetrics(reg prometheus.Registerer, namespace string) *GRPCMetrics {
	m := &GRPCMetrics{
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: namespace + "_grpc_requests_total",
			Help: "gRPC calls handled, by method and result code.",
		}, []string{"method", "code"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    namespace + "_grpc_request_duration_seconds",
			Help:    "gRPC call duration. Long-polling fetches are expected to be slow.",
			Buckets: []float64{.001, .005, .01, .05, .1, .5, 1, 5, 10, 20, 30},
		}, []string{"method"}),
	}
	reg.MustRegister(m.requests, m.duration)
	return m
}

// UnaryInterceptor records metrics, logs failures and turns a panic in a
// handler into an INTERNAL error instead of crashing the process.
//
// Successful calls are not logged: one line per call would drown out
// everything else at the message rates this system handles.
func (m *GRPCMetrics) UnaryInterceptor(log *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
		start := time.Now()
		defer func() {
			if r := recover(); r != nil {
				log.Error("panic in handler", "method", info.FullMethod, "panic", fmt.Sprint(r), "stack", string(debug.Stack()))
				resp, err = nil, status.Error(codes.Internal, "internal error")
			}
			code := status.Code(err)
			m.requests.WithLabelValues(info.FullMethod, code.String()).Inc()
			m.duration.WithLabelValues(info.FullMethod).Observe(time.Since(start).Seconds())
			switch code {
			case codes.OK, codes.Canceled, codes.InvalidArgument, codes.FailedPrecondition:
				// The caller's doing, or routine. Counted above, not logged.
			case codes.Internal, codes.Unknown, codes.DataLoss:
				log.Error("call failed", "method", info.FullMethod, "code", code.String(), "error", err)
			default: // Unavailable, ResourceExhausted, DeadlineExceeded: worth noticing
				log.Warn("call failed", "method", info.FullMethod, "code", code.String(), "error", err)
			}
		}()
		return handler(ctx, req)
	}
}
