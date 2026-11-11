package spacesync

import (
	"context"
	"errors"
	"fmt"

	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/space-sync/protocol"
)

type appCaller interface {
	Call(context.Context, string, any, any) error
}

type catalogue struct {
	revision string
	spaces   map[syntax.SpaceRef]struct{}
}

func fetchCatalogue(ctx context.Context, app appCaller) (catalogue, error) {
	if source, ok := app.(interface {
		Catalogue(context.Context) (catalogue, error)
	}); ok {
		return source.Catalogue(ctx)
	}
	for range 4 {
		result := catalogue{spaces: make(map[syntax.SpaceRef]struct{})}
		cursor := ""
		seen := make(map[string]bool)
		previous := ""
		restart := false
		for {
			var page protocol.ListManagedSpacesResult
			err := app.Call(ctx, "listManagedSpaces", protocol.ListManagedSpacesParams{Limit: 1000, Cursor: cursor}, &page)
			var failure *protocol.Error
			if cursor != "" && errors.As(err, &failure) && failure.Code == "InvalidRequest" {
				restart = true
				break
			}
			if err != nil {
				return catalogue{}, fmt.Errorf("loading app catalogue: %w", err)
			}
			if page.Spaces == nil || page.Revision == "" {
				return catalogue{}, errors.New("invalid app catalogue")
			}
			if cursor == "" {
				result.revision = page.Revision
			} else if result.revision != page.Revision {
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
