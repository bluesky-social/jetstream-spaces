// Package tombstone maintains namespace-qualified supersession and lifecycle fences.
package tombstone

import (
	"fmt"
	"maps"
	"strings"
	"sync"

	"github.com/bluesky-social/jetstream-spaces/jetstream/segment"
	"github.com/jcalabro/atmos/api/comatproto"
)

type RecordKey struct {
	Space      string
	DID        string
	Collection string
	Rkey       string
}

type RepoKey struct{ Space, DID string }

type DIDTombstone struct {
	Seq    uint64
	Reason string
}

type Snapshot struct {
	Records map[RecordKey]uint64
	// DIDs contains author-wide account deletions, never repo resets.
	DIDs   map[string]DIDTombstone
	Repos  map[RepoKey]DIDTombstone
	Spaces map[string]DIDTombstone
}

const entryOverheadBytes = 64

type Set struct {
	mu       sync.RWMutex
	snapshot Snapshot
	bytes    int64
}

func New() *Set { return &Set{snapshot: NewSnapshot()} }

func NewSnapshot() Snapshot {
	return Snapshot{Records: make(map[RecordKey]uint64), DIDs: make(map[string]DIDTombstone), Repos: make(map[RepoKey]DIDTombstone), Spaces: make(map[string]DIDTombstone)}
}

func (s *Set) Observe(ev *segment.Event) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	added, err := s.snapshot.observe(ev)
	s.bytes += added
	return err
}

func (s *Set) Snapshot() Snapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return Snapshot{Records: maps.Clone(s.snapshot.Records), DIDs: maps.Clone(s.snapshot.DIDs), Repos: maps.Clone(s.snapshot.Repos), Spaces: maps.Clone(s.snapshot.Spaces)}
}

func (s *Set) Evict(maxSeq uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for k, seq := range s.snapshot.Records {
		if seq <= maxSeq {
			delete(s.snapshot.Records, k)
			s.bytes -= recordEntryBytes(k)
		}
	}
	for k, ts := range s.snapshot.DIDs {
		if ts.Seq <= maxSeq {
			delete(s.snapshot.DIDs, k)
			s.bytes -= didEntryBytes(k)
		}
	}
	for k, ts := range s.snapshot.Repos {
		if ts.Seq <= maxSeq {
			delete(s.snapshot.Repos, k)
			s.bytes -= repoEntryBytes(k)
		}
	}
	for k, ts := range s.snapshot.Spaces {
		if ts.Seq <= maxSeq {
			delete(s.snapshot.Spaces, k)
			s.bytes -= didEntryBytes(k)
		}
	}
}

func (s *Set) Replace(snapshot Snapshot) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.snapshot = NewSnapshot()
	s.snapshot.Merge(snapshot)
	s.bytes = 0
	for k := range s.snapshot.Records {
		s.bytes += recordEntryBytes(k)
	}
	for k := range s.snapshot.DIDs {
		s.bytes += didEntryBytes(k)
	}
	for k := range s.snapshot.Repos {
		s.bytes += repoEntryBytes(k)
	}
	for k := range s.snapshot.Spaces {
		s.bytes += didEntryBytes(k)
	}
}

func (s *Set) Len() int           { s.mu.RLock(); defer s.mu.RUnlock(); return s.snapshot.Len() }
func (s *Set) ApproxBytes() int64 { s.mu.RLock(); defer s.mu.RUnlock(); return s.bytes }
func recordEntryBytes(k RecordKey) int64 {
	return int64(len(k.Space)+len(k.DID)+len(k.Collection)+len(k.Rkey)) + entryOverheadBytes
}
func repoEntryBytes(k RepoKey) int64 { return int64(len(k.Space)+len(k.DID)) + entryOverheadBytes }
func didEntryBytes(did string) int64 { return int64(len(did)) + entryOverheadBytes }

func Fold(events []segment.Event, watermark uint64) (Snapshot, error) {
	return FoldRange(events, watermark, ^uint64(0))
}
func FoldRange(events []segment.Event, lowExclusive, highInclusive uint64) (Snapshot, error) {
	out := NewSnapshot()
	for i := range events {
		if events[i].Seq <= lowExclusive || events[i].Seq > highInclusive {
			continue
		}
		if _, err := out.observe(&events[i]); err != nil {
			return Snapshot{}, err
		}
	}
	return out, nil
}
func (s Snapshot) Len() int    { return len(s.Records) + len(s.DIDs) + len(s.Repos) + len(s.Spaces) }
func (s Snapshot) Empty() bool { return s.Len() == 0 }

func (s Snapshot) ShouldDrop(ev *segment.Event) (bool, string) {
	// Whole-space fences remove every older private payload/metadata row.
	// Account fences additionally remove public materializations, but preserve
	// the original public identity/account/sync history and deletion marker.
	if ts, ok := s.Spaces[ev.Space]; ok && ts.Seq > ev.Seq {
		return true, ts.Reason
	}
	if ts, ok := s.DIDs[ev.DID]; ok && ts.Seq > ev.Seq && (ev.Space != "" || ev.Kind.IsMaterialization()) {
		return true, ts.Reason
	}
	if !ev.Kind.IsMaterialization() {
		return false, ""
	}
	if ts, ok := s.Repos[RepoKey{ev.Space, ev.DID}]; ok && ts.Seq > ev.Seq {
		return true, ts.Reason
	}
	if seq := s.Records[RecordKey{Space: ev.Space, DID: ev.DID, Collection: ev.Collection, Rkey: ev.Rkey}]; seq > ev.Seq {
		return true, "record"
	}
	return false, ""
}

func (s *Snapshot) Merge(other Snapshot) {
	if s.Records == nil {
		s.Records = make(map[RecordKey]uint64)
	}
	if s.DIDs == nil {
		s.DIDs = make(map[string]DIDTombstone)
	}
	if s.Repos == nil {
		s.Repos = make(map[RepoKey]DIDTombstone)
	}
	if s.Spaces == nil {
		s.Spaces = make(map[string]DIDTombstone)
	}
	for k, seq := range other.Records {
		if seq > s.Records[k] {
			s.Records[k] = seq
		}
	}
	for k, ts := range other.DIDs {
		if ts.Seq > s.DIDs[k].Seq {
			s.DIDs[k] = ts
		}
	}
	for k, ts := range other.Repos {
		if ts.Seq > s.Repos[k].Seq {
			s.Repos[k] = ts
		}
	}
	for k, ts := range other.Spaces {
		if ts.Seq > s.Spaces[k].Seq {
			s.Spaces[k] = ts
		}
	}
}

func (s *Snapshot) observe(ev *segment.Event) (int64, error) {
	switch ev.Kind {
	case segment.KindDelete, segment.KindUpdate:
		key := RecordKey{Space: ev.Space, DID: ev.DID, Collection: ev.Collection, Rkey: ev.Rkey}
		if old, ok := s.Records[key]; ok {
			if ev.Seq > old {
				s.Records[key] = ev.Seq
			}
			return 0, nil
		}
		key = RecordKey{Space: strings.Clone(ev.Space), DID: strings.Clone(ev.DID), Collection: strings.Clone(ev.Collection), Rkey: strings.Clone(ev.Rkey)}
		s.Records[key] = ev.Seq
		return recordEntryBytes(key), nil
	case segment.KindSync:
		return s.observeRepo(ev.Space, ev.DID, ev.Seq, "sync"), nil
	case segment.KindAccount:
		deleted, err := AccountDeleted(ev.Payload)
		if err != nil {
			return 0, fmt.Errorf("tombstone: decode account did=%s seq=%d: %w", ev.DID, ev.Seq, err)
		}
		if !deleted {
			return 0, nil
		}
		if old, ok := s.DIDs[ev.DID]; ok {
			if ev.Seq > old.Seq {
				s.DIDs[ev.DID] = DIDTombstone{ev.Seq, "account"}
			}
			return 0, nil
		}
		did := strings.Clone(ev.DID)
		s.DIDs[did] = DIDTombstone{ev.Seq, "account"}
		return didEntryBytes(did), nil
	case segment.KindScope:
		scope, err := segment.UnmarshalScope(ev.Payload)
		if err != nil {
			return 0, fmt.Errorf("tombstone: scope seq=%d: %w", ev.Seq, err)
		}
		if scope.Operation == "repoRemoved" {
			return s.observeRepo(ev.Space, ev.DID, ev.Seq, "repoRemoved"), nil
		}
		if scope.Operation != "spaceDeleted" || ev.Space == "" || ev.DID != "" {
			return 0, fmt.Errorf("tombstone: invalid scope seq=%d", ev.Seq)
		}
		if old, ok := s.Spaces[ev.Space]; ok {
			if ev.Seq > old.Seq {
				s.Spaces[ev.Space] = DIDTombstone{ev.Seq, "space"}
			}
			return 0, nil
		}
		space := strings.Clone(ev.Space)
		s.Spaces[space] = DIDTombstone{ev.Seq, "space"}
		return didEntryBytes(space), nil
	}
	return 0, nil
}

func (s *Snapshot) observeRepo(space, did string, seq uint64, reason string) int64 {
	key := RepoKey{space, did}
	if old, ok := s.Repos[key]; ok {
		if seq > old.Seq {
			s.Repos[key] = DIDTombstone{seq, reason}
		}
		return 0
	}
	key = RepoKey{strings.Clone(space), strings.Clone(did)}
	s.Repos[key] = DIDTombstone{seq, reason}
	return repoEntryBytes(key)
}

// AccountDeleted reports only genuine inactive/deleted account payloads.
func AccountDeleted(payload []byte) (bool, error) {
	var acc comatproto.SyncSubscribeRepos_Account
	if err := acc.UnmarshalCBOR(payload); err != nil {
		return false, err
	}
	return !acc.Active && acc.Status.HasVal() && acc.Status.Val() == "deleted", nil
}
