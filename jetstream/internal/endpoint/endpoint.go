// Package endpoint names the public and Spaces Jetstream APIs without changing
// the shared event schemas or archive formats.
package endpoint

// Family selects a complete API surface. Its zero value is public Jetstream.
type Family uint8

const (
	Public Family = iota
	Spaces
)

// Method identifies an operation shared by both API families.
type Method uint8

const (
	SubscribeEvents Method = iota
	PlanSnapshot
	ListSegments
	GetSegment
	GetBlock
	GetZstdDictionary
)

const publicNamespace = "network.bsky.jetstream"
const spacesNamespace = publicNamespace + ".spaces"

var names = [2][6]string{
	Public: {
		SubscribeEvents:   publicNamespace + ".subscribeEvents",
		PlanSnapshot:      publicNamespace + ".planSnapshot",
		ListSegments:      publicNamespace + ".listSegments",
		GetSegment:        publicNamespace + ".getSegment",
		GetBlock:          publicNamespace + ".getBlock",
		GetZstdDictionary: publicNamespace + ".getZstdDictionary",
	},
	Spaces: {
		SubscribeEvents:   spacesNamespace + ".subscribeEvents",
		PlanSnapshot:      spacesNamespace + ".planSnapshot",
		ListSegments:      spacesNamespace + ".listSegments",
		GetSegment:        spacesNamespace + ".getSegment",
		GetBlock:          spacesNamespace + ".getBlock",
		GetZstdDictionary: spacesNamespace + ".getZstdDictionary",
	},
}

var paths = [2][6]string{
	Public: {
		SubscribeEvents:   "/xrpc/" + publicNamespace + ".subscribeEvents",
		PlanSnapshot:      "/xrpc/" + publicNamespace + ".planSnapshot",
		ListSegments:      "/xrpc/" + publicNamespace + ".listSegments",
		GetSegment:        "/xrpc/" + publicNamespace + ".getSegment",
		GetBlock:          "/xrpc/" + publicNamespace + ".getBlock",
		GetZstdDictionary: "/xrpc/" + publicNamespace + ".getZstdDictionary",
	},
	Spaces: {
		SubscribeEvents:   "/xrpc/" + spacesNamespace + ".subscribeEvents",
		PlanSnapshot:      "/xrpc/" + spacesNamespace + ".planSnapshot",
		ListSegments:      "/xrpc/" + spacesNamespace + ".listSegments",
		GetSegment:        "/xrpc/" + spacesNamespace + ".getSegment",
		GetBlock:          "/xrpc/" + spacesNamespace + ".getBlock",
		GetZstdDictionary: "/xrpc/" + spacesNamespace + ".getZstdDictionary",
	},
}

// NSID returns the method's Lexicon identifier.
func (f Family) NSID(method Method) string { return names[f][method] }

// Path returns the method's HTTP path.
func (f Family) Path(method Method) string { return paths[f][method] }
