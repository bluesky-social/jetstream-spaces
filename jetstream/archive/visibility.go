package archive

import (
	"encoding/base64"
	"errors"
	"strings"

	"github.com/bluesky-social/jetstream-spaces/jetstream/internal/tombstone"
	"github.com/bluesky-social/jetstream-spaces/jetstream/segment"
	"github.com/cockroachdb/pebble/v2"
	"github.com/jcalabro/atmos/api/comatproto"
)

const deactivatedPrefix = "archive/deactivated/"
const visibilityVersionKey = "archive/visibilityVersion"

type lifecycleChange struct {
	fences      tombstone.Snapshot
	account     bool
	deactivated bool
}

func lifecycleEvent(ev segment.Event) (lifecycleChange, error) {
	var change lifecycleChange
	switch ev.Kind {
	case segment.KindScope:
		scope, err := segment.UnmarshalScope(ev.Payload)
		if err != nil {
			return change, err
		}
		if scope.Operation == "spaceDeleted" {
			change.fences.Spaces = map[string]tombstone.DIDTombstone{ev.Space: {Seq: ev.Seq, Reason: "space"}}
		}
	case segment.KindAccount:
		var account comatproto.SyncSubscribeRepos_Account
		if err := account.UnmarshalCBOR(ev.Payload); err != nil {
			return change, err
		}
		change.account = ev.Space == ""
		if !account.Active && account.Status.HasVal() {
			switch account.Status.Val() {
			case "deactivated":
				change.deactivated = true
			case "deleted":
				change.fences.DIDs = map[string]tombstone.DIDTombstone{ev.DID: {Seq: ev.Seq, Reason: "account"}}
			}
		}
	}
	return change, nil
}

func stageVisibility(b *pebble.Batch, changes map[string]bool) error {
	for did, hidden := range changes {
		key := []byte(deactivatedPrefix + encodePart(did))
		if hidden {
			if err := b.Set(key, []byte("1"), nil); err != nil {
				return err
			}
		} else if err := b.Delete(key, nil); err != nil {
			return err
		}
	}
	return nil
}

func (c *coordinator) setVisibility(did string, hidden bool) {
	if hidden {
		if c.deactivated == nil {
			c.deactivated = make(map[string]bool)
		}
		c.deactivated[strings.Clone(did)] = true
	} else {
		delete(c.deactivated, did)
	}
}

func (c *coordinator) loadVisibility() error {
	rows, err := scanOwned(c.state.store, []byte(deactivatedPrefix))
	if err != nil {
		return err
	}
	for _, row := range rows {
		did, err := base64.RawURLEncoding.DecodeString(string(row.Key[len(deactivatedPrefix):]))
		if err != nil || len(did) == 0 || string(row.Value) != "1" {
			return errors.New("archive: corrupt reversible account visibility")
		}
		c.setVisibility(string(did), true)
	}
	return nil
}
