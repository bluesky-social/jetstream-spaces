package jetstream

import (
	"errors"
	"fmt"
)

// ErrFatal marks a terminal stream failure: the engine has aborted and will
// deliver no further events. It distinguishes a doomed stream (plan
// rejection, a cutover guarantee broken) from a recoverable
// per-entry hiccup (a single bad segment, a transient live read error) that the
// stream continues past. Consumers test for it with errors.Is(err, ErrFatal)
// and should stop and surface a non-zero status rather than logging and
// continuing.
var ErrFatal = errors.New("jetstream: fatal stream error")

// fatal wraps err so errors.Is(_, ErrFatal) reports true while preserving the
// original error for unwrapping and message context.
func fatal(err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%w: %w", ErrFatal, err)
}

var (
	errSkipFrame          = errors.New("jetstream: skip live frame")
	errLiveDictRejected   = errors.New("jetstream: live zstd dictionary rejected")
	errInvalidDictionary  = errors.New("jetstream: unusable zstd dictionary")
	errLiveInvalidRequest = errors.New("jetstream: live request rejected")
)

// CursorTooOldError means the saved live cursor is outside the retention window.
type CursorTooOldError struct{}

func (*CursorTooOldError) Error() string { return "jetstream: live cursor too old" }

// ErrLiveCursorTooOld signals that archive recovery or a fresh capture is required.
var ErrLiveCursorTooOld = &CursorTooOldError{}

// frameError marks a consumed bad message that leaves the connection usable.
type frameError struct {
	err error
}

func (e *frameError) Error() string { return e.err.Error() }
func (e *frameError) Unwrap() error { return e.err }

// permanentError preserves the cause of a request that must not be retried.
type permanentError struct {
	err error
}

func (e *permanentError) Error() string { return e.err.Error() }
func (e *permanentError) Unwrap() error { return e.err }
