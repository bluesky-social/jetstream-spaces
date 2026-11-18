package jetstreamspaces

import "errors"

// Untrusted network/protocol data never poisons or crashes the archive. Local
// staging, source-state corruption and canonical writer failures are different:
// they must stop rather than masquerade as missing upstream coverage.
type upstreamFailure struct{ err error }

func (e *upstreamFailure) Error() string { return e.err.Error() }
func (e *upstreamFailure) Unwrap() error { return e.err }
func sourceFailure(err error) error {
	if err == nil {
		return nil
	}
	if isLocalFailure(err) {
		return err
	}
	return &upstreamFailure{err}
}

type localFailure struct{ err error }

func (e *localFailure) Error() string { return e.err.Error() }
func (e *localFailure) Unwrap() error { return e.err }
func localFailureOf(err error) error {
	if err == nil {
		return nil
	}
	return &localFailure{err}
}
func isLocalFailure(err error) bool { var failure *localFailure; return errors.As(err, &failure) }

func retryableSourceFailure(err error) bool {
	if err == nil {
		return true
	}
	switch failure := err.(type) {
	case *upstreamFailure:
		return !isLocalFailure(failure)
	case interface{ Unwrap() []error }:
		for _, child := range failure.Unwrap() {
			if !retryableSourceFailure(child) {
				return false
			}
		}
		return true
	case interface{ Unwrap() error }:
		return retryableSourceFailure(failure.Unwrap())
	default:
		return false
	}
}
