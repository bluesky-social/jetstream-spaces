package spaces

import (
	"context"
	"encoding/json"
	"fmt"

	lexutil "github.com/bluesky-social/indigo/lex/util"
)

// DefsRepoRemoved is the wire representation of com.atproto.space.defs#repoRemoved.
type DefsRepoRemoved struct {
	LexiconTypeID string  `json:"$type,omitempty"`
	PrevSpaceRev  *string `json:"prevSpaceRev,omitempty"`
	Repo          string  `json:"repo"`
	SpaceRev      string  `json:"spaceRev"`
}

// DefsRepoWrite is the wire representation of com.atproto.space.defs#repoWrite.
type DefsRepoWrite struct {
	LexiconTypeID string           `json:"$type,omitempty"`
	Data          lexutil.LexBytes `json:"data"`
	PrevSpaceRev  *string          `json:"prevSpaceRev,omitempty"`
	Repo          string           `json:"repo"`
	RepoRev       string           `json:"repoRev"`
	SpaceRev      string           `json:"spaceRev"`
}

type getDelegationTokenOutput struct {
	Token string `json:"token"`
}

func xrpcGetDelegationToken(ctx context.Context, c lexutil.LexClient, space string) (*getDelegationTokenOutput, error) {
	var out getDelegationTokenOutput
	params := map[string]any{"space": space}
	if err := c.LexDo(ctx, lexutil.Query, "", "com.atproto.space.getDelegationToken", params, nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// AuthorizeSpaceSyncInput is the wire input of com.atproto.space.authorizeSpaceSync.
type AuthorizeSpaceSyncInput struct {
	ClientAttestation *string                   `json:"clientAttestation,omitempty"`
	CredentialKey     string                    `json:"credentialKey"`
	DelegationToken   *string                   `json:"delegationToken,omitempty"`
	Notify            *AuthorizeSpaceSyncNotify `json:"notify,omitempty"`
	Space             string                    `json:"space"`
}

// AuthorizeSpaceSyncNotify is com.atproto.space.authorizeSpaceSync#notify.
type AuthorizeSpaceSyncNotify struct {
	LexiconTypeID string `json:"$type,omitempty"`
	Endpoint      string `json:"endpoint"`
	Token         string `json:"token"`
}

// AuthorizeSpaceSyncOutput is the wire output of com.atproto.space.authorizeSpaceSync.
type AuthorizeSpaceSyncOutput struct {
	Credential string  `json:"credential"`
	SpaceRev   *string `json:"spaceRev,omitempty"`
}

func xrpcAuthorizeSpaceSync(ctx context.Context, c lexutil.LexClient, input *AuthorizeSpaceSyncInput) (*AuthorizeSpaceSyncOutput, error) {
	var out AuthorizeSpaceSyncOutput
	if err := c.LexDo(ctx, lexutil.Procedure, "application/json", "com.atproto.space.authorizeSpaceSync", nil, input, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// ListWritersOutput is the wire output of com.atproto.space.listWriters.
type ListWritersOutput struct {
	Cursor *string                `json:"cursor,omitempty"`
	Repos  []ListWritersReposElem `json:"repos"`
}

// ListWritersReposElem is an open union element in ListWritersOutput.Repos.
type ListWritersReposElem struct {
	RepoRemoved *DefsRepoRemoved
	RepoWrite   *DefsRepoWrite
	Unknown     json.RawMessage
}

func (t ListWritersReposElem) MarshalJSON() ([]byte, error) {
	if t.RepoRemoved != nil {
		v := *t.RepoRemoved
		v.LexiconTypeID = "com.atproto.space.defs#repoRemoved"
		return json.Marshal(&v)
	}
	if t.RepoWrite != nil {
		v := *t.RepoWrite
		v.LexiconTypeID = "com.atproto.space.defs#repoWrite"
		return json.Marshal(&v)
	}
	if t.Unknown != nil {
		typ, err := lexutil.TypeExtract(t.Unknown)
		if err != nil {
			return nil, err
		}
		if typ == "" {
			return nil, fmt.Errorf("union variant must have a nonempty $type")
		}
		return json.Marshal(t.Unknown)
	}
	return nil, fmt.Errorf("can not marshal empty union as JSON")
}

func (t *ListWritersReposElem) UnmarshalJSON(b []byte) error {
	*t = ListWritersReposElem{}
	typ, err := lexutil.TypeExtract(b)
	if err != nil {
		return err
	}
	if typ == "" {
		return fmt.Errorf("union variant must have a nonempty $type")
	}
	switch typ {
	case "com.atproto.space.defs#repoRemoved":
		var value DefsRepoRemoved
		if err := json.Unmarshal(b, &value); err != nil {
			return err
		}
		t.RepoRemoved = &value
		return nil
	case "com.atproto.space.defs#repoWrite":
		var value DefsRepoWrite
		if err := json.Unmarshal(b, &value); err != nil {
			return err
		}
		t.RepoWrite = &value
		return nil
	default:
		t.Unknown = append(json.RawMessage(nil), b...)
		return nil
	}
}

func xrpcListWriters(ctx context.Context, c lexutil.LexClient, cursor *string, limit *int64, space string) (*ListWritersOutput, error) {
	var out ListWritersOutput
	params := map[string]any{"space": space}
	if cursor != nil {
		params["cursor"] = *cursor
	}
	if limit != nil {
		params["limit"] = *limit
	}
	if err := c.LexDo(ctx, lexutil.Query, "", "com.atproto.space.listWriters", params, nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// ListRepoOpsOutput is the wire output of com.atproto.space.listRepoOps.
type ListRepoOpsOutput struct {
	Commit *Commit              `json:"commit,omitempty"`
	Cursor *string              `json:"cursor,omitempty"`
	Ops    []ListRepoOpsOpEntry `json:"ops"`
}

// ListRepoOpsOpEntry is com.atproto.space.listRepoOps#opEntry.
type ListRepoOpsOpEntry struct {
	LexiconTypeID string           `json:"$type,omitempty"`
	CID           *string          `json:"cid"`
	Collection    string           `json:"collection"`
	Prev          *string          `json:"prev"`
	Rev           string           `json:"rev"`
	Rkey          string           `json:"rkey"`
	Value         *json.RawMessage `json:"value,omitempty"`
}

type getRecordOutput struct {
	CID   string          `json:"cid"`
	URI   string          `json:"uri"`
	Value json.RawMessage `json:"value"`
}

type getLatestCommitOutput struct {
	Commit *Commit `json:"commit"`
}

// ConfirmRegistrationInput is the wire input of com.atproto.space.confirmRegistration.
type ConfirmRegistrationInput struct {
	Challenge string `json:"challenge"`
	Space     string `json:"space"`
	Token     string `json:"token"`
}

// ConfirmRegistrationOutput is the wire output of com.atproto.space.confirmRegistration.
type ConfirmRegistrationOutput struct {
	Challenge string `json:"challenge"`
}

// NotifySpaceUpdateInput is the wire input of com.atproto.space.notifySpaceUpdate.
type NotifySpaceUpdateInput struct {
	Space  string                       `json:"space"`
	Token  string                       `json:"token"`
	Update NotifySpaceUpdateInputUpdate `json:"update"`
}

// NotifySpaceUpdateInputUpdate is the open union in NotifySpaceUpdateInput.Update.
type NotifySpaceUpdateInputUpdate struct {
	RepoRemoved         *DefsRepoRemoved
	RepoWrite           *DefsRepoWrite
	RegistrationExpired *NotifySpaceUpdateRegistrationExpired
	SpaceDeleted        *NotifySpaceUpdateSpaceDeleted
	Unknown             json.RawMessage
}

func (t NotifySpaceUpdateInputUpdate) MarshalJSON() ([]byte, error) {
	if t.RepoRemoved != nil {
		v := *t.RepoRemoved
		v.LexiconTypeID = "com.atproto.space.defs#repoRemoved"
		return json.Marshal(&v)
	}
	if t.RepoWrite != nil {
		v := *t.RepoWrite
		v.LexiconTypeID = "com.atproto.space.defs#repoWrite"
		return json.Marshal(&v)
	}
	if t.RegistrationExpired != nil {
		v := *t.RegistrationExpired
		v.LexiconTypeID = "com.atproto.space.notifySpaceUpdate#registrationExpired"
		return json.Marshal(&v)
	}
	if t.SpaceDeleted != nil {
		v := *t.SpaceDeleted
		v.LexiconTypeID = "com.atproto.space.notifySpaceUpdate#spaceDeleted"
		return json.Marshal(&v)
	}
	if t.Unknown != nil {
		typ, err := lexutil.TypeExtract(t.Unknown)
		if err != nil {
			return nil, err
		}
		if typ == "" {
			return nil, fmt.Errorf("union variant must have a nonempty $type")
		}
		return json.Marshal(t.Unknown)
	}
	return nil, fmt.Errorf("can not marshal empty union as JSON")
}

func (t *NotifySpaceUpdateInputUpdate) UnmarshalJSON(b []byte) error {
	*t = NotifySpaceUpdateInputUpdate{}
	typ, err := lexutil.TypeExtract(b)
	if err != nil {
		return err
	}
	if typ == "" {
		return fmt.Errorf("union variant must have a nonempty $type")
	}
	switch typ {
	case "com.atproto.space.defs#repoRemoved":
		var value DefsRepoRemoved
		if err := json.Unmarshal(b, &value); err != nil {
			return err
		}
		t.RepoRemoved = &value
		return nil
	case "com.atproto.space.defs#repoWrite":
		var value DefsRepoWrite
		if err := json.Unmarshal(b, &value); err != nil {
			return err
		}
		t.RepoWrite = &value
		return nil
	case "com.atproto.space.notifySpaceUpdate#registrationExpired":
		var value NotifySpaceUpdateRegistrationExpired
		if err := json.Unmarshal(b, &value); err != nil {
			return err
		}
		t.RegistrationExpired = &value
		return nil
	case "com.atproto.space.notifySpaceUpdate#spaceDeleted":
		var value NotifySpaceUpdateSpaceDeleted
		if err := json.Unmarshal(b, &value); err != nil {
			return err
		}
		t.SpaceDeleted = &value
		return nil
	default:
		t.Unknown = append(json.RawMessage(nil), b...)
		return nil
	}
}

// NotifySpaceUpdateRegistrationExpired is com.atproto.space.notifySpaceUpdate#registrationExpired.
type NotifySpaceUpdateRegistrationExpired struct {
	LexiconTypeID string `json:"$type,omitempty"`
	SpaceRev      string `json:"spaceRev"`
}

// NotifySpaceUpdateSpaceDeleted is com.atproto.space.notifySpaceUpdate#spaceDeleted.
type NotifySpaceUpdateSpaceDeleted struct {
	LexiconTypeID string `json:"$type,omitempty"`
}
