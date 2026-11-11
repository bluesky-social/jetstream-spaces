package segment

// Kind discriminates authored data and service-owned lifecycle event rows.
// Values are persisted on disk and must not be renumbered.
type Kind uint8

const (
	KindCreate       Kind = 1
	KindUpdate       Kind = 2
	KindDelete       Kind = 3
	KindIdentity     Kind = 4
	KindAccount      Kind = 5
	KindSync         Kind = 6
	KindCreateResync Kind = 7
	KindScope        Kind = 8
)

// Valid reports whether k is one of the persisted event kinds.
func (k Kind) Valid() bool {
	return k >= KindCreate && k <= KindScope
}

// IsCommit reports whether k is rendered as a commit-shaped Jetstream event.
func (k Kind) IsCommit() bool {
	switch k {
	case KindCreate, KindUpdate, KindDelete, KindCreateResync:
		return true
	default:
		return false
	}
}

// IsMaterialization reports whether k carries record bytes that materialize
// the current value for a repo path.
func (k Kind) IsMaterialization() bool {
	switch k {
	case KindCreate, KindUpdate, KindCreateResync:
		return true
	default:
		return false
	}
}

// IsResyncReplacement reports whether k is a Sync 1.1 resync replacement row.
func (k Kind) IsResyncReplacement() bool {
	return k == KindCreateResync
}

// Event is one row inside a segment block.
//
// Variable-length fields are constrained to fit in their on-disk
// length columns. DID and (in v2) Space, Collection and Rkey allow
// 65535 bytes; v1 Collection/Rkey and both versions' Rev allow 255.
// Payload allows math.MaxUint32 bytes. Space is empty for public rows;
// non-empty spaces and scope markers require format v2.
//
// WitnessedAt and IndexedAt are unix microseconds. IndexedAt == 0
// means "no operator-supplied timestamp" (docs/README.md §3.2).
//
// Non-commit kinds typically have no collection or rkey. Scope rows require
// a space, canonical ScopeData payload, an author only for repoRemoved and
// no author revision. Other kinds retain their original permissive layout.
type Event struct {
	Seq         uint64
	WitnessedAt int64
	IndexedAt   int64
	// UpstreamRelayCursor is the relay subscribeRepos cursor that produced
	// this event. It is carried in memory for internal consumers (sync-state
	// hosting promotion, the simulator oracle); it is not on any subscriber
	// wire and the current segment block format does not persist it.
	UpstreamRelayCursor int64
	Kind                Kind

	// Space identifies the original record namespace, not its author.
	// The empty string is the public namespace.
	Space      string
	DID        string
	Collection string
	Rkey       string
	Rev        string

	// Payload holds the raw DAG-CBOR record bytes. Treat as
	// read-only: on the decode path Payload aliases the decompressed
	// block buffer, so mutating it would mutate the source for every
	// other event sharing that block. Callers that need to modify
	// must clone via append([]byte(nil), p...) first.
	Payload []byte
}

// DisplayTimeUS resolves the timestamp shown to subscribers on the wire
// (the event's time_us). It applies the sentinel-0 fallback from
// docs/README.md §3.2: when an operator has imported an indexed_at value
// (IndexedAt != 0) that display value wins; otherwise it falls back to
// WitnessedAt, the immutable time Jetstream first saw the event.
//
// Absent any timestamp import every IndexedAt column is 0, so this
// returns WitnessedAt for every event — display == witnessed, matching
// pre-import behavior exactly.
func (e *Event) DisplayTimeUS() int64 {
	if e.IndexedAt != 0 {
		return e.IndexedAt
	}
	return e.WitnessedAt
}
