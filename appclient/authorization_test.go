package appclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func authorizationBody(ids []string) string {
	raw, _ := json.Marshal(struct {
		Space string   `json:"space"`
		IDs   []string `json:"excludeGrantIds,omitempty"`
	}{refA.String(), ids})
	return string(raw)
}
func TestAuthorizationStrictRequestBounds(t *testing.T) {
	t.Parallel()

	calls := 0
	s := server(t, &memoryBackend{authorize: func(context.Context, AuthorizationRequest, func(Authorization) error) error {
		calls++
		return ErrNoEligibleGrant
	}})
	for _, raw := range []string{`null`, `[]`, `{}`, `{} {}`, `{"space":"` + refA.String() + `","unexpected":true}`, `{"space":"at://handle.example/space/com.example.board/a"}`, authorizationBody(make([]string, 9)), authorizationBody([]string{strings.Repeat("界", 257)}), strings.Repeat(" ", 16<<10) + authorizationBody(nil), `{"space":"` + refA.String() + `","excludeGrantIds":null}`} {
		_, err := invoke(s, "getAuthorization", raw)
		assertCode(t, err, "InvalidRequest")
	}
	require.Equal(t, 0, calls, "invalid requests reached backend")
	_, err := invoke(s, "getAuthorization", authorizationBody([]string{strings.Repeat("界", 256)}))
	assertCode(t, err, "NoEligibleGrant")
	require.Equal(t, 1, calls, "256-character ID rejected")
}
func TestAuthorizationWritesInsidePolicyGuard(t *testing.T) {
	t.Parallel()

	guarded, calls := false, 0
	s := server(t, &memoryBackend{authorize: func(ctx context.Context, request AuthorizationRequest, respond func(Authorization) error) error {
		calls++
		deadline, ok := ctx.Deadline()
		if !ok || time.Until(deadline) > 12*time.Second || request.Space != refA || len(request.ExcludeGrantIDs) != 1 || request.ExcludeGrantIDs[0] != "previous" {
			t.Fatal("wrong request or deadline")
		}
		guarded = true
		defer func() { guarded = false }()
		return respond(Authorization{DelegationToken: fmt.Sprintf("fresh-%d", calls), GrantID: "current"})
	}})
	for i := 1; i <= 2; i++ {
		err := s.handleRequest(context.Background(), "getAuthorization", json.RawMessage(authorizationBody([]string{"previous"})), func(value any) error {
			if !guarded {
				t.Fatal("write outside policy guard")
			}
			raw, err := json.Marshal(value)
			if err != nil {
				return err
			}
			var result struct {
				Space string `json:"space"`
				Token string `json:"delegationToken"`
				Grant string `json:"grantId"`
			}
			if err := json.Unmarshal(raw, &result); err != nil {
				return err
			}
			if result.Space != refA.String() || result.Token != fmt.Sprintf("fresh-%d", i) || result.Grant != "current" || strings.Contains(string(raw), "clientAttestation") {
				t.Fatal("wrong fresh proof response")
			}
			return nil
		})
		require.NoError(t, err)
	}
}
func TestAuthorizationErrorsAreSanitized(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		err  error
		code string
	}{{ErrSpaceNotManaged, "SpaceNotManaged"}, {ErrNoEligibleGrant, "NoEligibleGrant"}, {ErrInsufficientScope, "InsufficientScope"}, {ErrUnavailable, "Unavailable"}, {errors.New("private-proof"), "InternalServerError"}, {nil, "InternalServerError"}} {
		s := server(t, &memoryBackend{authorize: func(context.Context, AuthorizationRequest, func(Authorization) error) error {
			if tc.err == nil {
				return nil
			}
			return fmt.Errorf("private-proof: %w", tc.err)
		}})
		_, err := invoke(s, "getAuthorization", authorizationBody(nil))
		assertCode(t, err, tc.code)
		require.NotContains(t, err.Error(), "private-proof", "secret leaked")
	}
}
func TestAuthorizationResponseBounds(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		proof Authorization
		code  string
	}{
		{Authorization{DelegationToken: strings.Repeat("x", 8192), GrantID: strings.Repeat("界", 256), ClientAttestation: strings.Repeat("a", 8192)}, ""},
		{Authorization{GrantID: "grant"}, "Unavailable"},
		{Authorization{DelegationToken: strings.Repeat("x", 8193), GrantID: "grant"}, "Unavailable"},
		{Authorization{DelegationToken: "token"}, "InternalServerError"},
		{Authorization{DelegationToken: "token", GrantID: strings.Repeat("界", 257)}, "InternalServerError"},
		{Authorization{DelegationToken: "token", GrantID: "grant", ClientAttestation: strings.Repeat("a", 8193)}, "InternalServerError"},
		{Authorization{DelegationToken: strings.Repeat("\x00", 8192), GrantID: "grant", ClientAttestation: strings.Repeat("\x00", 8192)}, "InternalServerError"},
		{Authorization{DelegationToken: "token", GrantID: "excluded"}, "NoEligibleGrant"},
	} {
		s := server(t, &memoryBackend{authorize: func(_ context.Context, _ AuthorizationRequest, respond func(Authorization) error) error {
			return respond(tc.proof)
		}})
		result, err := invoke(s, "getAuthorization", authorizationBody([]string{"excluded"}))
		if tc.code != "" {
			assertCode(t, err, tc.code)
		} else {
			require.False(t, err != nil || len(result) > authorizationResponseLimit, "wrong response: %v", err)
		}
	}
}
func TestAuthorizationCallbackLifetime(t *testing.T) {
	t.Parallel()

	var retained func(Authorization) error
	s := server(t, &memoryBackend{authorize: func(_ context.Context, _ AuthorizationRequest, respond func(Authorization) error) error {
		retained = respond
		return nil
	}})
	_, err := invoke(s, "getAuthorization", authorizationBody(nil))
	assertCode(t, err, "InternalServerError")
	require.False(t, retained(Authorization{DelegationToken: "token", GrantID: "grant"}) == nil, "retained callback accepted")
	writes := 0
	s.backend = &memoryBackend{authorize: func(_ context.Context, _ AuthorizationRequest, respond func(Authorization) error) error {
		if err := respond(Authorization{DelegationToken: "token", GrantID: "grant"}); err != nil {
			return err
		}
		if respond(Authorization{DelegationToken: "token", GrantID: "grant"}) == nil {
			t.Fatal("duplicate callback accepted")
		}
		return errors.New("private after response")
	}}
	err = s.handleRequest(context.Background(), "getAuthorization", json.RawMessage(authorizationBody(nil)), func(any) error { writes++; return nil })
	require.False(t, err != nil || writes != 1, "response overwritten: %v, %d", err, writes)
}
