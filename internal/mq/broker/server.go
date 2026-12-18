package broker

import (
	"context"
	"errors"
	"math"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/tap"
	"google.golang.org/protobuf/types/known/durationpb"

	"gputelemetry/internal/mq/wal"
	mqv1 "gputelemetry/proto/mq/v1"
)

// Server exposes a Queue over gRPC.
type Server struct {
	mqv1.UnimplementedQueueServiceServer
	q *Queue
}

// NewServer returns the gRPC service for q.
func NewServer(q *Queue) *Server { return &Server{q: q} }

// LimitPublishes returns a server option that answers RESOURCE_EXHAUSTED to a
// Publish as soon as its headers arrive, if the queue's limit of publishes in
// flight (Options.MaxInflight) is already reached. The queue enforces the same
// limit, but only after gRPC has read and decoded the whole request, up to the
// server's message size limit; this makes the limit bound that memory too.
//
// A slot is held until the stream ends, which is when its context is cancelled,
// so it is also freed when the connection drops or the deadline passes.
func (s *Server) LimitPublishes() grpc.ServerOption {
	slots := make(chan struct{}, s.q.opts.MaxInflight)
	return grpc.InTapHandle(func(ctx context.Context, info *tap.Info) (context.Context, error) {
		if info.FullMethodName != mqv1.QueueService_Publish_FullMethodName {
			return ctx, nil
		}
		select {
		case slots <- struct{}{}:
			context.AfterFunc(ctx, func() { <-slots })
			return ctx, nil
		default:
			s.q.busy.Add(1)
			return ctx, status.Error(codes.ResourceExhausted, "broker is busy")
		}
	})
}

// Publish implements mqv1.QueueServiceServer.
func (s *Server) Publish(ctx context.Context, req *mqv1.PublishRequest) (*mqv1.PublishResponse, error) {
	msgs := make([]Message, len(req.GetMessages()))
	for i, m := range req.GetMessages() {
		msgs[i] = Message{ID: m.GetId(), Payload: m.GetPayload()}
	}
	first, err := s.q.Publish(ctx, msgs)
	if err != nil {
		return nil, s.toStatus(err)
	}
	return &mqv1.PublishResponse{FirstOffset: first}, nil
}

// Fetch implements mqv1.QueueServiceServer.
func (s *Server) Fetch(ctx context.Context, req *mqv1.FetchRequest) (*mqv1.FetchResponse, error) {
	n := int(min(req.GetMaxMessages(), math.MaxInt32))
	ds, err := s.q.Fetch(ctx, n, req.GetMaxWait().AsDuration())
	if err != nil {
		return nil, s.toStatus(err)
	}
	resp := &mqv1.FetchResponse{
		LogId:      s.q.LogID(),
		LeaseTtl:   durationpb.New(s.q.LeaseTTL()),
		Deliveries: make([]*mqv1.Delivery, len(ds)),
	}
	for i, d := range ds {
		resp.Deliveries[i] = &mqv1.Delivery{
			Offset:  d.Offset,
			Attempt: d.Attempt,
			Message: &mqv1.Message{Id: d.Message.ID, Payload: d.Message.Payload},
		}
	}
	return resp, nil
}

// Ack implements mqv1.QueueServiceServer.
func (s *Server) Ack(_ context.Context, req *mqv1.AckRequest) (*mqv1.AckResponse, error) {
	n, err := s.q.Ack(req.GetLogId(), req.GetOffsets())
	if err != nil {
		return nil, s.toStatus(err)
	}
	return &mqv1.AckResponse{Acked: uint32(n)}, nil
}

// toStatus converts an error to the gRPC status that clients react to. Clients
// get a short message; details of unexpected errors go to the log only.
func (s *Server) toStatus(err error) error {
	switch {
	case errors.Is(err, ErrInvalid), errors.Is(err, wal.ErrTooLarge):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, wal.ErrFull):
		return status.Error(codes.ResourceExhausted, "broker disk limit reached")
	case errors.Is(err, ErrBusy):
		return status.Error(codes.ResourceExhausted, "broker is busy")
	case errors.Is(err, ErrClosed), errors.Is(err, wal.ErrClosed), errors.Is(err, wal.ErrFailed):
		return status.Error(codes.Unavailable, "broker is shutting down or unavailable")
	case errors.Is(err, ErrWrongLog):
		return status.Error(codes.FailedPrecondition, "log ID does not match this broker's log")
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, "request cancelled")
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, "deadline exceeded")
	}
	s.q.lg.Error("request failed", "error", err)
	return status.Error(codes.Internal, "internal error")
}
