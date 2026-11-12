package jetstream

// The Spaces schemas retain their public definitions. Their generated wrappers
// and the com.atproto definitions are needed only while resolving schema refs;
// the runtime uses the shared event payloads and atmos's com.atproto types.
// The generator version comes from the root module's pinned atmos dependency.
//go:generate go run github.com/jcalabro/atmos/cmd/lexgen -lexdir ../lexicons -config lexgen.json
//go:generate rm -rf .lexgen-scratch
