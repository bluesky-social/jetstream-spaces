package appclient_test

import (
	"context"
	"log"
	"os"
	"os/signal"

	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/space-sync/appclient"
)

type exampleBackend []syntax.SpaceRef

func (b exampleBackend) ListManagedSpaces(context.Context) ([]syntax.SpaceRef, error) { return b, nil }
func (b exampleBackend) Authorize(_ context.Context, request appclient.AuthorizationRequest, _ func(appclient.Authorization) error) error {
	for _, ref := range b {
		if ref == request.Space {
			return appclient.ErrNoEligibleGrant
		}
	}
	return appclient.ErrSpaceNotManaged
}

func ExampleNew() {
	// Use the same secret configured on the local daemon. Do not expose it to
	// browsers. A real backend reads membership and saved consent from app storage.
	client, err := appclient.New(appclient.Config{
		SyncURL:      "http://localhost:3003",
		BrokerSecret: os.Getenv("SPACE_SYNC_BROKER_SECRET"),
		Backend:      exampleBackend{},
	})
	if err != nil {
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	// Run serves the app's catalogue and authorization requests until shutdown,
	// reconnecting automatically if the local daemon restarts.
	if err := client.Run(ctx); err != nil && ctx.Err() == nil {
		log.Print(err)
	}
}
