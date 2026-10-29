package appserver_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"

	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/space-sync/appserver"
)

// exampleBackend is an immutable snapshot with no saved user grants.
// A real app reads its own database and also recognizes retained deletion
// markers in IsKnownSpace.
type exampleBackend []syntax.SpaceRef

func (c exampleBackend) ListManagedSpaces(context.Context) ([]syntax.SpaceRef, error) {
	return c, nil
}

func (c exampleBackend) IsKnownSpace(_ context.Context, ref syntax.SpaceRef) (bool, error) {
	for _, space := range c {
		if space == ref {
			return true, nil
		}
	}
	return false, nil
}

func (c exampleBackend) Authorize(ctx context.Context, request appserver.AuthorizationRequest, respond func(appserver.Authorization) error) error {
	managed, err := c.IsKnownSpace(ctx, request.Space)
	if err != nil {
		return err
	}
	if !managed {
		return appserver.ErrSpaceNotManaged
	}
	// This example has no saved user grants. After login, an app uses
	// its saved grant to obtain fresh proofs, checks its policy again,
	// and calls respond under its policy guard. See Backend.Authorize.
	return appserver.ErrNoEligibleGrant
}

func ExampleNew() {
	const space = "at://did:web:alice.example/space/com.example.board/self"
	const brokerSecret = "example-broker-secret"
	backend := exampleBackend{syntax.SpaceRef(space)}

	server, err := appserver.New(appserver.Config{
		SyncURL:             "http://127.0.0.1:3002",
		NotificationService: "did:web:app.example#space-sync",
		BrokerSecret:        brokerSecret,
		Backend:             backend,
	})
	if err != nil {
		panic(err)
	}

	// Serve these routers on separate public and trusted private listeners.
	publicMux := http.NewServeMux()
	privateMux := http.NewServeMux()
	if err := server.RegisterPublic(publicMux); err != nil {
		panic(err)
	}
	if err := server.RegisterPrivate(privateMux); err != nil {
		panic(err)
	}

	const cataloguePath = "/xrpc/network.bsky.spacesync.listManagedSpaces"
	response := httptest.NewRecorder()
	privateMux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, cataloguePath, nil))
	var page struct {
		Spaces []string `json:"spaces"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &page); err != nil {
		panic(err)
	}
	fmt.Println("Catalogue:", response.Code, page.Spaces[0])

	response = httptest.NewRecorder()
	publicMux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, cataloguePath, nil))
	fmt.Println("Public catalogue:", response.Code)

	body := bytes.NewBufferString(`{"space":"` + space + `"}`)
	request := httptest.NewRequest(http.MethodPost, "/xrpc/network.bsky.spacesync.getAuthorization", body)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Authorization", "Bearer "+brokerSecret)
	response = httptest.NewRecorder()
	privateMux.ServeHTTP(response, request)
	var failure struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &failure); err != nil {
		panic(err)
	}
	fmt.Println("Authorization:", response.Code, failure.Error)

	// Output:
	// Catalogue: 200 at://did:web:alice.example/space/com.example.board/self
	// Public catalogue: 404
	// Authorization: 400 NoEligibleGrant
}
