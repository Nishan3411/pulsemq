package broker

import (
	"context"
	"errors"

	"github.com/Nishan3411/pulsemq/internal/record"
	"github.com/Nishan3411/pulsemq/internal/replication"
	"github.com/Nishan3411/pulsemq/internal/rpc"
	"github.com/Nishan3411/pulsemq/internal/storage"
	"github.com/Nishan3411/pulsemq/internal/wire"
)

func errNotLeader() error { return wire.Errf(wire.CodeNotLeader, "leadership moved; retry") }

func errNotReady(format string, a ...any) error { return wire.Errf(wire.CodeNotReady, format, a...) }

func badRequest(format string, a ...any) error {
	return wire.Errf(wire.CodeBadRequest, format, a...)
}

// wireErr maps internal errors of an operation that had no effect.
func wireErr(err error) error {
	var we *wire.Error
	switch {
	case err == nil || errors.As(err, &we):
		return err
	case errors.Is(err, replication.ErrNotLeader), errors.Is(err, replication.ErrRemoved), errors.Is(err, storage.ErrClosed):
		return errNotLeader()
	case errors.Is(err, storage.ErrOffsetRange):
		return wire.Errf(wire.CodeOffsetRange, "%v", err)
	case errors.Is(err, record.ErrCorrupt), errors.Is(err, record.ErrShort):
		return wire.Errf(wire.CodeCorrupt, "%v", err)
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return wire.Errf(wire.CodeTimeout, "request timed out")
	}
	return wire.Errf(wire.CodeInternal, "%v", err)
}

// unknownOutcome maps the failure to confirm a write that was already appended.
// It must never be reported as "not written": the record may still commit.
func unknownOutcome(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, replication.ErrNotLeader) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, replication.ErrRemoved) || errors.Is(err, rpc.ErrClosed) {
		return wire.Errf(wire.CodeTimeout, "write was not confirmed and may or may not have been stored; retry with the same producer sequence")
	}
	return wireErr(err)
}
