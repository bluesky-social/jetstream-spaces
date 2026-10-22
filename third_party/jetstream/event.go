package jetstream

// Kind discriminates the firehose event type carried by an Event. The string
// values match the Jetstream JSON wire format.
type Kind string

const (
	// KindCommit is a record create, update, delete, or resync replacement.
	// Commit is non-nil.
	KindCommit Kind = "commit"
	// KindIdentity is a #identity event (handle/DID-doc change). Identity is non-nil.
	KindIdentity Kind = "identity"
	// KindAccount is a #account event (hosting-status change). Account is non-nil.
	KindAccount Kind = "account"
	// KindSync is a #sync event (repo divergence / resync). Sync is non-nil.
	// Sync events are delivered during archive replay and on the live tail.
	KindSync Kind = "sync"
	// KindScope is a sequenced service-owned repo or space removal. Scope is non-nil.
	KindScope Kind = "scope"
)

// Operation is the kind of mutation a commit Event carries.
type Operation string

const (
	OpCreate Operation = "create"
	OpUpdate Operation = "update"
	OpDelete Operation = "delete"
)

// Event is a single, decoded firehose event delivered to the caller. It is
// identical in shape regardless of whether it was replayed from the sealed
// archive or received from the live tail, so callers need not distinguish the
// transport that produced it.
//
// Exactly one of Commit, Identity, Account, Sync, or Scope is non-nil, selected
// by Kind. Scoped records retain their original author DID and record address.
type Event struct {
	// DID is the original author; empty for a space-wide scope marker.
	DID string `json:"did,omitempty"`
	// Space is the original SpaceRef namespace; empty means public.
	Space string `json:"space,omitempty"`

	// Seq is Jetstream's monotonic per-event sequence number (the cursor).
	// Persist the last seen Seq (via Batch.LastCursor) to resume later.
	Seq uint64 `json:"cursor"`

	// TimeUS is the event's display timestamp, microseconds since the Unix
	// epoch: the operator-imported indexed_at value if one was set, otherwise
	// the witnessed_at time Jetstream first saw the event. It is not the
	// record's client-supplied createdAt. Absent any timestamp import, this
	// is simply the server's ingest (witnessed) time.
	TimeUS int64 `json:"time_us"`

	// Kind selects which of the payload pointers below is populated.
	Kind Kind `json:"kind"`

	Commit   *Commit   `json:"commit,omitempty"`
	Identity *Identity `json:"identity,omitempty"`
	Account  *Account  `json:"account,omitempty"`
	Sync     *Sync     `json:"sync,omitempty"`
	Scope    *Scope    `json:"scope,omitempty"`
}

// Commit describes a single record mutation. The JSON tags mirror the
// Jetstream wire shape so json.Marshal(Event) yields the familiar payload.
type Commit struct {
	// Operation is create, update, or delete.
	Operation Operation `json:"operation"`

	// Collection is the record's NSID, e.g. "app.bsky.feed.post".
	Collection string `json:"collection"`

	// Rkey is the record key within the collection.
	Rkey string `json:"rkey"`

	// Rev is the repo revision that produced this commit.
	Rev string `json:"rev"`

	// CID is the content identifier of the record. Empty for deletes.
	CID string `json:"cid,omitempty"`

	// Record is the decoded record as a generic atproto object. nil for
	// deletes. Callers that want typed records can decode RecordCBOR with
	// their own lexicon codegen.
	Record map[string]any `json:"record,omitempty"`

	// RecordCBOR is the record's canonical DAG-CBOR encoding. On the archive
	// path it is the segment payload; on the live path the client reconstructs
	// it from the atproto JSON record according to DRISL. nil for deletes.
	// Marshals to base64 in JSON output.
	RecordCBOR []byte `json:"record_cbor,omitempty"`
}

// Identity is a #identity event: a change to an account's handle or DID
// document.
type Identity struct {
	DID    string `json:"did"`
	Handle string `json:"handle,omitempty"` // empty if not present in the event
	Seq    int64  `json:"seq"`              // upstream relay sequence number carried by the event
	Time   string `json:"time"`             // RFC3339 timestamp from the upstream event
}

// Account is a #account event: a change to an account's hosting status.
type Account struct {
	DID    string `json:"did"`
	Active bool   `json:"active"`
	// Status is the inactive reason (e.g. "deleted", "suspended",
	// "takendown") when Active is false; empty when Active is true.
	Status string `json:"status,omitempty"`
	Seq    int64  `json:"seq"`
	Time   string `json:"time"`
}

// Sync is a #sync event: the upstream signaled a repo divergence requiring a
// resync. The authoritative replacement records follow as their own commit
// events.
type Sync struct {
	DID  string `json:"did"`
	Rev  string `json:"rev"`
	Seq  int64  `json:"seq"`
	Time string `json:"time"`
}

// Scope is a service-owned lifecycle action, not an authored record deletion.
// repoRemoved removes (Event.Space, Event.DID); spaceDeleted removes the whole
// Event.Space namespace. LastKnownRev is an observation, not a removal revision.
type Scope struct {
	Operation    string `json:"operation"`
	Cause        string `json:"cause,omitempty"`
	LastKnownRev string `json:"lastKnownRev,omitempty"`
}
