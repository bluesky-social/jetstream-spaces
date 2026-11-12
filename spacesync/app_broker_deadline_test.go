package spacesync

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"
)

func TestAppBrokerCallerDeadlineDoesNotCloseSharedConnection(t *testing.T) {
	t.Parallel()

	broker, server := appBrokerTestNew(t, nil)
	ctx := appBrokerTestContext(t)
	conn := appBrokerTestDial(t, ctx, server)
	short, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	finished := make(chan error, 1)
	go func() { finished <- broker.Call(short, "slow", struct{}{}, new(struct{})) }()
	request := appBrokerTestReadMessage(t, ctx, conn)
	select {
	case err := <-finished:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Call = %v", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// A reply to an expired call is valid, but cannot complete a later call.
	appBrokerTestWriteMessage(t, ctx, conn, map[string]any{"id": request.ID, "result": map[string]bool{"stale": true}})
	var result struct {
		Fresh bool `json:"fresh"`
	}
	go func() { finished <- broker.Call(ctx, "fresh", struct{}{}, &result) }()
	next := appBrokerTestReadMessage(t, ctx, conn)
	if next.ID == request.ID {
		t.Fatal("request ID was reused")
	}
	appBrokerTestWriteMessage(t, ctx, conn, map[string]any{"id": next.ID, "result": map[string]bool{"fresh": true}})
	if err := <-finished; err != nil || !result.Fresh {
		t.Fatalf("fresh call = %+v, %v", result, err)
	}
}

func TestAppBrokerReceiverCancelsHandlerAtRequestDeadline(t *testing.T) {
	t.Parallel()

	canceled := make(chan error, 1)
	_, server := appBrokerTestNew(t, func(ctx context.Context, _ string, _ json.RawMessage, _ func(any) error) error {
		<-ctx.Done()
		canceled <- ctx.Err()
		return ctx.Err()
	})
	ctx, cancel := context.WithTimeout(t.Context(), 16*time.Second)
	defer cancel()
	conn := appBrokerTestDial(t, ctx, server)
	appBrokerTestWriteMessage(t, ctx, conn, map[string]any{"id": "1", "method": "wait", "params": struct{}{}})
	select {
	case err := <-canceled:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("handler context = %v", err)
		}
	case <-ctx.Done():
		t.Fatal("handler did not receive its deadline")
	}
}

func TestAppBrokerResponseCallbackCannotOutliveHandler(t *testing.T) {
	t.Parallel()

	callbacks := make(chan func(any) error, 1)
	_, server := appBrokerTestNew(t, func(_ context.Context, _ string, _ json.RawMessage, respond func(any) error) error {
		callbacks <- respond
		return nil
	})
	ctx := appBrokerTestContext(t)
	conn := appBrokerTestDial(t, ctx, server)
	appBrokerTestWriteMessage(t, ctx, conn, map[string]any{"id": "1", "method": "first", "params": struct{}{}})
	if message := appBrokerTestReadMessage(t, ctx, conn); message.ID != "1" || message.Error != "InternalServerError" {
		t.Fatalf("response = %+v", message)
	}
	callback := <-callbacks
	if err := callback(struct{}{}); err == nil {
		t.Fatal("callback remained active after handler returned")
	}
	appBrokerTestWriteMessage(t, ctx, conn, map[string]any{"id": "2", "method": "next", "params": struct{}{}})
	if message := appBrokerTestReadMessage(t, ctx, conn); message.ID != "2" {
		t.Fatalf("late callback wrote a response: %+v", message)
	}
}
