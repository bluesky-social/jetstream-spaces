// Package spacefilter matches space types consistently across live and archive delivery.
package spacefilter

import (
	"fmt"

	"github.com/bluesky-social/indigo/atproto/syntax"
)

const MaxTypes = 100

// Validate checks exact space-type NSIDs and caps the raw selector count.
func Validate(types []string) error {
	if len(types) > MaxTypes {
		return fmt.Errorf("too many spaceTypes values: %d > %d", len(types), MaxTypes)
	}
	for _, value := range types {
		if _, err := syntax.ParseNSID(value); err != nil {
			return fmt.Errorf("invalid space type %q: %w", value, err)
		}
	}
	return nil
}

// Filter is an immutable set of exact types. A nil filter matches all events.
type Filter map[string]struct{}

// New compiles types after Validate. It copies the input and removes duplicates.
func New(types []string) Filter {
	if len(types) == 0 {
		return nil
	}
	f := make(Filter, len(types))
	for _, value := range types {
		f[value] = struct{}{}
	}
	return f
}

// Matches retains unscoped account/identity events when globalLifecycle is true.
// Malformed nonempty references never match an explicit selection.
func (f Filter) Matches(space string, globalLifecycle bool) bool {
	if f == nil {
		return true
	}
	if space == "" {
		return globalLifecycle
	}
	ref, err := syntax.ParseSpaceRef(space)
	if err != nil {
		return false
	}
	_, ok := f[ref.SpaceType().String()]
	return ok
}
