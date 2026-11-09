package jetstream

import "context"

// dataProvider implements a fixed wire contract. Calls may run concurrently;
// reconnects, compression fallback, and progress certification belong to the engine.
type dataProvider interface {
	PlanSnapshot(context.Context, planRequest) (*archivePlan, error)
	DownloadSegment(context.Context, string, uint16) ([]byte, error)
	DownloadBlock(context.Context, string, uint64, uint16) ([]byte, error)
	GetZstdDictionary(context.Context) ([]byte, error)
	SubscribeEvents(context.Context, subscribeRequest) (eventStream, error)
}

type providerFactory func(host string, cfg config) dataProvider

type subscribeRequest struct {
	Cursor         uint64
	FromTip        bool // Omit cursor; false explicitly requests replay even at zero.
	Kinds          []Kind
	DIDs           []string
	Collections    []string
	Progress       bool
	ZstdDictionary []byte
}

// eventStream has one reader and never reconnects internally.
type eventStream interface {
	// errSkipFrame with nil info is unknown data and blocks coverage. frameError
	// consumes one bad frame but leaves the connection usable. Other errors end it.
	Read(context.Context) (Event, *liveInfo, error)
	// Close is idempotent, releases socket/decoder resources, and unblocks Read.
	Close() error
}
