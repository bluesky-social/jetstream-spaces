package appwire

import (
	"fmt"
	"slices"

	"github.com/bluesky-social/indigo/atproto/syntax"
)

// Scope is a set of exact space-type NSIDs. Nil means every type.
type Scope map[syntax.NSID]struct{}

// ParseScope accepts nil for plain /app and up to 100 exact type names otherwise.
func ParseScope(types []string) (Scope, error) {
	if types == nil {
		return nil, nil
	}
	if len(types) == 0 || len(types) > 100 {
		return nil, fmt.Errorf("appwire: spaceTypes requires 1 through 100 values")
	}
	scope := make(Scope, len(types))
	for _, raw := range types {
		typeID, err := syntax.ParseNSID(raw)
		if err != nil {
			return nil, fmt.Errorf("appwire: invalid space type %q", raw)
		}
		scope[typeID.Normalize()] = struct{}{}
	}
	return scope, nil
}

func (s Scope) Allows(ref syntax.SpaceRef) bool {
	if s == nil {
		return true
	}
	_, ok := s[ref.SpaceType().Normalize()]
	return ok
}

func (s Scope) Overlaps(other Scope) bool {
	if s == nil || other == nil {
		return true
	}
	for value := range s {
		if _, ok := other[value]; ok {
			return true
		}
	}
	return false
}

func (s Scope) Types() []string {
	if s == nil {
		return nil
	}
	values := make([]string, 0, len(s))
	for value := range s {
		values = append(values, value.String())
	}
	slices.Sort(values)
	return values
}
