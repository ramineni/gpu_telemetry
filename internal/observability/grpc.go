package observability

import (
	"context"
	"log/slog"
	"runtime/debug"

	grpcprom "github.com/grpc-ecosystem/go-grpc-middleware/providers/prometheus"
	"github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/logging"
	"github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/recovery"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// NewGRPCMetrics returns the standard grpc_server_* metrics, with buckets that
// also suit long-polling fetches. The caller registers them.
func NewGRPCMetrics() *grpcprom.ServerMetrics {
	return grpcprom.NewServerMetrics(grpcprom.WithServerHandlingTimeHistogram(
		grpcprom.WithHistogramBuckets([]float64{.001, .005, .01, .05, .1, .5, 1, 5, 10, 20, 30}),
	))
}

// UnaryInterceptors returns a server option that records metrics, logs failed
// calls and turns a panic in a handler into an INTERNAL error instead of
// crashing the process. Recovery is innermost, so panics are also counted.
func UnaryInterceptors(m *grpcprom.ServerMetrics, log *slog.Logger) grpc.ServerOption {
	return grpc.ChainUnaryInterceptor(
		m.UnaryServerInterceptor(),
		logging.UnaryServerInterceptor(failureLogger(log),
			logging.WithLogOnEvents(logging.FinishCall), logging.WithLevels(callLevel)),
		recovery.UnaryServerInterceptor(recovery.WithRecoveryHandlerContext(func(ctx context.Context, p any) error {
			method, _ := grpc.Method(ctx)
			log.Error("panic in handler", "method", method, "panic", p, "stack", string(debug.Stack()))
			return status.Error(codes.Internal, "internal error")
		})),
	)
}

// callLevel maps a result to a log level. Debug marks routine outcomes and
// mistakes by the caller, which failureLogger drops.
func callLevel(code codes.Code) logging.Level {
	switch code {
	case codes.OK, codes.Canceled, codes.InvalidArgument, codes.FailedPrecondition:
		return logging.LevelDebug
	case codes.Internal, codes.Unknown, codes.DataLoss:
		return logging.LevelError
	default: // Unavailable, ResourceExhausted, DeadlineExceeded: worth noticing
		return logging.LevelWarn
	}
}

// failureLogger passes warnings and errors to log. Other calls are only
// counted: a line for each would drown out everything else.
func failureLogger(log *slog.Logger) logging.Logger {
	return logging.LoggerFunc(func(ctx context.Context, level logging.Level, msg string, fields ...any) {
		if level >= logging.LevelWarn {
			log.Log(ctx, slog.Level(level), msg, fields...)
		}
	})
}
