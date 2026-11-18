package main

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/jetstream-spaces/appclient"
	"github.com/bluesky-social/jetstream-spaces/protocol"
	"github.com/stretchr/testify/require"
)

func TestSpaceHintRetriesTemporaryFailures(t *testing.T) {
	t.Parallel()

	for _, failure := range []error{&protocol.Error{Code: protocol.CodeUnavailable}, context.DeadlineExceeded} {
		t.Run(failure.Error(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				calls := 0
				start := time.Now()
				ref := syntax.SpaceRef(webSpaceRef)
				err := retrySpaceHint(t.Context(), ref, func(ctx context.Context, got syntax.SpaceRef) error {
					calls++
					if got != ref {
						t.Fatalf("retry changed the space: %q", got)
					}
					if calls < 3 {
						return failure
					}
					return nil
				})
				if err != nil || calls != 3 || time.Since(start) <= 0 || time.Since(start) >= hintRetryBudget {
					t.Fatalf("retry recovery: calls=%d elapsed=%s err=%v", calls, time.Since(start), err)
				}
			})
		})
	}
}

func TestSpaceHintStopsAfterSuccessOrPermanentFailure(t *testing.T) {
	t.Parallel()

	for _, failure := range []error{nil, &protocol.Error{Code: protocol.CodeInvalidRequest}, &protocol.Error{Code: protocol.CodeMethodNotFound}, &protocol.Error{Code: protocol.CodeInternalServerError}, errors.New("unexpected failure"), context.Canceled} {
		name := "success"
		if failure != nil {
			name = failure.Error()
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				calls := 0
				start := time.Now()
				err := retrySpaceHint(t.Context(), syntax.SpaceRef(webSpaceRef), func(context.Context, syntax.SpaceRef) error {
					calls++
					return failure
				})
				if !errors.Is(err, failure) || calls != 1 || time.Since(start) != 0 {
					t.Fatalf("unexpected retry: calls=%d elapsed=%s err=%v", calls, time.Since(start), err)
				}
			})
		})
	}
}

func TestSpaceHintRetryBudgetIncludesCallsAndBackoff(t *testing.T) {
	t.Parallel()

	for _, slow := range []bool{false, true} {
		for _, budget := range []time.Duration{hintRetryBudget, 150 * time.Millisecond} {
			t.Run(fmt.Sprintf("slow=%v/budget=%s", slow, budget), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					ctx, cancel := context.WithTimeout(t.Context(), budget)
					defer cancel()
					calls := 0
					start := time.Now()
					err := retrySpaceHint(ctx, syntax.SpaceRef(webSpaceRef), func(ctx context.Context, _ syntax.SpaceRef) error {
						calls++
						if slow {
							<-ctx.Done()
							return ctx.Err()
						}
						return &protocol.Error{Code: protocol.CodeUnavailable}
					})
					if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != budget || calls == 0 || (slow && calls != 1) {
						t.Fatalf("retry exceeded budget: calls=%d elapsed=%s budget=%s err=%v", calls, time.Since(start), budget, err)
					}
				})
			})
		}
	}
}

func TestSpaceHintCancellationStopsBackoff(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		calls := 0
		done := make(chan error, 1)
		go func() {
			done <- retrySpaceHint(ctx, syntax.SpaceRef(webSpaceRef), func(context.Context, syntax.SpaceRef) error {
				calls++
				return &protocol.Error{Code: protocol.CodeUnavailable}
			})
		}()
		synctest.Wait()
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) || calls != 1 {
			t.Fatalf("canceled retry continued: calls=%d err=%v", calls, err)
		}
	})
}

func TestSpaceHintFailurePreservesCommittedCatalogue(t *testing.T) {
	t.Parallel()

	a := webTestApp(t)
	if _, err := a.store.DB.ExecContext(t.Context(), "INSERT INTO spaces(space,owner,handle,created_at) VALUES(?,?,?,?)", webSpaceRef, webOwnerDID, "alice.example", time.Now().UTC().Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	client, err := appclient.New(appclient.Config{SyncURL: "http://127.0.0.1:1", BrokerSecret: "test", Backend: trailSyncBackend{Store: a.store, app: a}})
	require.NoError(t, err)
	a.appClient = client // No connection: every attempt returns Unavailable.
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		a.notifySpaceHint(t.Context(), syntax.SpaceRef(webSpaceRef))
		if time.Since(start) != hintRetryBudget {
			t.Fatalf("hint delivery did not honor its budget: elapsed=%s", time.Since(start))
		}
	})
	space, err := a.ownSpace(t.Context(), webOwnerDID)
	require.False(t, err != nil || space.Space != webSpaceRef, "hint failure changed the catalogue: space=%+v err=%v", space, err)
}
