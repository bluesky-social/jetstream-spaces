package spacesync

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"syscall"
	"time"

	spacesyncapi "github.com/bluesky-social/space-sync/api/spacesync"
	"github.com/bluesky-social/indigo/atproto/syntax"
)

const catalogueBodyLimit = 4 << 20

// App integration traffic deliberately ignores environment proxies and redirects.
var catalogueHTTPClient = &http.Client{
	Transport: &http.Transport{DialContext: (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second, Control: func(network, address string, _ syscall.RawConn) error {
		host, _, err := net.SplitHostPort(address)
		if err != nil {
			return err
		}
		if (network != "tcp4" && network != "tcp6") || !isLocalHost(host) {
			return errors.New("app catalogue resolved outside the allowed local network")
		}
		return nil
	}}).DialContext, ForceAttemptHTTP2: true, MaxIdleConns: 10, IdleConnTimeout: 90 * time.Second, TLSHandshakeTimeout: 10 * time.Second, ExpectContinueTimeout: time.Second},
	CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
		return errors.New("app catalogue redirects are not allowed")
	}, Timeout: 30 * time.Second,
}

type catalogue struct {
	service, revision string
	spaces            map[syntax.SpaceRef]struct{}
}

func fetchCatalogue(ctx context.Context, appURL string) (catalogue, error) {
	for range 4 {
		result := catalogue{spaces: make(map[syntax.SpaceRef]struct{})}
		cursor := ""
		seen := make(map[string]bool)
		previous := ""
		restart := false
		for {
			u, err := LocalRootURL(appURL)
			if err != nil {
				return catalogue{}, err
			}
			u.Path = "/xrpc/network.bsky.spacesync.listManagedSpaces"
			q := u.Query()
			q.Set("limit", "1000")
			if cursor != "" {
				q.Set("cursor", cursor)
			}
			u.RawQuery = q.Encode()
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
			if err != nil {
				return catalogue{}, err
			}
			resp, err := catalogueHTTPClient.Do(req)
			if err != nil {
				return catalogue{}, fmt.Errorf("loading app catalogue: %w", err)
			}
			if resp.StatusCode == http.StatusBadRequest && cursor != "" {
				resp.Body.Close()
				restart = true
				break
			}
			if resp.StatusCode != http.StatusOK {
				resp.Body.Close()
				return catalogue{}, fmt.Errorf("loading app catalogue: HTTP %d", resp.StatusCode)
			}
			// Keep the explicit transport so pagination retains strict body and JSON limits.
			var page spacesyncapi.SpacesyncListManagedSpaces_Output
			limited := &io.LimitedReader{R: resp.Body, N: catalogueBodyLimit + 1}
			decoder := json.NewDecoder(limited)
			err = decoder.Decode(&page)
			if err == nil {
				var extra any
				if decoder.Decode(&extra) != io.EOF {
					err = errors.New("catalogue must contain one JSON object")
				}
			}
			closeErr := resp.Body.Close()
			if err != nil {
				return catalogue{}, fmt.Errorf("decoding app catalogue: %w", err)
			}
			if closeErr != nil {
				return catalogue{}, closeErr
			}
			if limited.N == 0 || page.Spaces == nil || page.Revision == "" {
				return catalogue{}, errors.New("invalid or oversized app catalogue")
			}
			service := ""
			if page.Service != nil {
				service = *page.Service
				if err := validateService(service); err != nil {
					return catalogue{}, err
				}
			}
			if cursor == "" {
				result.service = service
				result.revision = page.Revision
			} else if result.revision != page.Revision || result.service != service {
				restart = true
				break
			}
			for _, raw := range page.Spaces {
				ref, err := syntax.ParseSpaceRef(raw)
				if err != nil {
					return catalogue{}, fmt.Errorf("invalid catalogue space %q: %w", raw, err)
				}
				if raw <= previous {
					return catalogue{}, errors.New("catalogue spaces must be strictly ordered")
				}
				previous = raw
				result.spaces[ref] = struct{}{}
			}
			if page.Cursor == nil {
				return result, nil
			}
			if *page.Cursor == "" || seen[*page.Cursor] {
				return catalogue{}, errors.New("catalogue repeats an empty or previous pagination cursor")
			}
			seen[*page.Cursor] = true
			cursor = *page.Cursor
		}
		if !restart {
			break
		}
	}
	return catalogue{}, errors.New("app catalogue changed repeatedly during pagination")
}

func validateService(service string) error {
	parts := strings.SplitN(service, "#", 3)
	if _, err := syntax.ParseDID(parts[0]); err != nil {
		return fmt.Errorf("invalid notification service DID: %w", err)
	}
	if len(parts) > 2 || (len(parts) == 2 && parts[1] == "") || strings.ContainsAny(service, " \t\r\n") {
		return errors.New("invalid notification service fragment")
	}
	return nil
}
