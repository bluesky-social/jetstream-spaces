package spaces

import (
	"encoding/base64"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"

	"github.com/bluesky-social/indigo/atproto/atdata"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/hyphacoop/go-dasl/drisl"
)

const commitVersion int64 = 1
const commitType = "com.atproto.space.defs#commit"

var strictDRISLDecMode = func() drisl.DecMode {
	mode, err := drisl.DecOptions{
		Int64RangeOnly: true,
		NoFloats:       true,
	}.DecMode()
	if err != nil {
		panic(err)
	}
	return mode
}()

// Commit describes a Spaces repo snapshot. Authentication is supplied separately
// for each response, never serialized into the commit.
type Commit struct {
	Version  int64
	Repo     syntax.DID
	Space    syntax.SpaceRef
	Revision syntax.TID
	Data     [32]byte
}

// NewCommit constructs a commit for the supplied repo digest and revision.
func NewCommit(data [32]byte, revision syntax.TID, space syntax.SpaceRef, author syntax.DID) (*Commit, error) {
	c := &Commit{Version: commitVersion, Repo: author, Space: space, Revision: revision, Data: data}
	if err := c.validate(); err != nil {
		return nil, err
	}
	return c, nil
}

// Verify checks the commit's structure, requested repo binding, and response MAC.
// The caller must establish the shared secret with the author's trusted KEM key.
func (c *Commit) Verify(space syntax.SpaceRef, author syntax.DID, authentication *MACVerification) error {
	if err := c.validate(); err != nil {
		return err
	}
	if c.Space != space || c.Repo != author {
		return fmt.Errorf("spaces commit does not match requested space and author")
	}
	authenticated, err := authentication.commit()
	if err != nil {
		return err
	}
	if *authenticated != *c {
		return fmt.Errorf("spaces commit header does not match response")
	}
	return nil
}

func (c *Commit) validate() error {
	if c == nil {
		return fmt.Errorf("missing Spaces commit")
	}
	if c.Version != commitVersion {
		return fmt.Errorf("unsupported Spaces commit version: %d", c.Version)
	}
	if _, err := syntax.ParseDID(c.Repo.String()); err != nil {
		return fmt.Errorf("invalid Spaces commit repo: %w", err)
	}
	if _, err := syntax.ParseSpaceRef(c.Space.String()); err != nil {
		return fmt.Errorf("invalid Spaces commit space: %w", err)
	}
	if _, err := syntax.ParseTID(c.Revision.String()); err != nil {
		return fmt.Errorf("invalid Spaces commit revision: %w", err)
	}
	return nil
}

type commitBytesMarshalJSON struct {
	Bytes string `json:"$bytes"`
}

type commitMarshalJSON struct {
	Version  int64                  `json:"ver"`
	Repo     syntax.DID             `json:"repo"`
	Space    syntax.SpaceRef        `json:"space"`
	Revision syntax.TID             `json:"rev"`
	Data     commitBytesMarshalJSON `json:"data"`
}

// MarshalJSON encodes a commit with a protocol $bytes object for data.
func (c Commit) MarshalJSON() ([]byte, error) {
	if err := c.validate(); err != nil {
		return nil, err
	}
	return json.Marshal(commitMarshalJSON{
		Version:  c.Version,
		Repo:     c.Repo,
		Space:    c.Space,
		Revision: c.Revision,
		Data:     commitBytesMarshalJSON{Bytes: base64.RawStdEncoding.EncodeToString(c.Data[:])},
	})
}

type commitBytesUnmarshalJSON struct {
	Bytes *string `json:"$bytes"`
}

type commitUnmarshalJSON struct {
	Type     jsontext.Value            `json:"$type,omitempty"`
	Version  *int64                    `json:"ver"`
	Repo     *string                   `json:"repo"`
	Space    *string                   `json:"space"`
	Revision *string                   `json:"rev"`
	Data     *commitBytesUnmarshalJSON `json:"data"`
}

// UnmarshalJSON decodes a commit, leaving the receiver unchanged on error.
// An optional $type must name com.atproto.space.defs#commit.
// Uses encoding/json/v2 with strict member matching, duplicate-key rejection,
// and unknown-member rejection at every nesting level.
func (c *Commit) UnmarshalJSON(data []byte) error {
	if len(data) > atdata.MAX_JSON_RECORD_SIZE {
		return fmt.Errorf("spaces commit JSON exceeds maximum size")
	}
	var wire commitUnmarshalJSON
	if err := json.Unmarshal(data, &wire, json.RejectUnknownMembers(true)); err != nil {
		return err
	}
	if len(wire.Type) > 0 {
		var typ string
		if err := json.Unmarshal(wire.Type, &typ); err != nil || typ != commitType {
			return fmt.Errorf("invalid Spaces commit $type")
		}
	}
	if wire.Version == nil || wire.Repo == nil || wire.Space == nil || wire.Revision == nil {
		return fmt.Errorf("missing required Spaces commit fields")
	}
	if wire.Data == nil || wire.Data.Bytes == nil {
		return fmt.Errorf("spaces commit data must be a $bytes object")
	}
	decoded, err := base64.RawStdEncoding.Strict().DecodeString(*wire.Data.Bytes)
	if err != nil {
		return fmt.Errorf("invalid Spaces commit $bytes: %w", err)
	}
	if len(decoded) != 32 {
		return fmt.Errorf("spaces commit data must be 32 bytes")
	}
	out := Commit{
		Version:  *wire.Version,
		Repo:     syntax.DID(*wire.Repo),
		Space:    syntax.SpaceRef(*wire.Space),
		Revision: syntax.TID(*wire.Revision),
		Data:     [32]byte(decoded),
	}
	if err := out.validate(); err != nil {
		return err
	}
	*c = out
	return nil
}

// decodeSTARCommitMeta decodes canonical DRISL metadata from a STAR archive header.
// go-dasl/drisl enforces canonical map key ordering, minimal integer encodings,
// no duplicate keys, no indefinite lengths, no floats, and no trailing bytes.
func decodeSTARCommitMeta(data []byte) (*Commit, error) {
	if len(data) > atdata.MAX_CBOR_RECORD_SIZE {
		return nil, fmt.Errorf("spaces commit CBOR exceeds maximum size")
	}
	var raw map[string]any
	if err := strictDRISLDecMode.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("invalid Spaces STAR metadata CBOR: %w", err)
	}
	if len(raw) != 6 {
		return nil, fmt.Errorf("spaces STAR metadata requires six fields, got %d", len(raw))
	}
	typ, ok := raw["$type"].(string)
	if !ok || typ != repoArchiveType {
		return nil, fmt.Errorf("invalid Spaces STAR metadata $type")
	}
	ver, ok := raw["ver"].(uint64)
	if !ok || ver != uint64(commitVersion) {
		return nil, fmt.Errorf("unsupported Spaces commit version")
	}
	repo, ok := raw["repo"].(string)
	if !ok {
		return nil, fmt.Errorf("invalid Spaces commit repo")
	}
	space, ok := raw["space"].(string)
	if !ok {
		return nil, fmt.Errorf("invalid Spaces commit space")
	}
	rev, ok := raw["rev"].(string)
	if !ok {
		return nil, fmt.Errorf("invalid Spaces commit rev")
	}
	digest, ok := raw["data"].([]byte)
	if !ok || len(digest) != 32 {
		return nil, fmt.Errorf("spaces commit data must be a 32-byte CBOR byte string")
	}
	commit := &Commit{
		Version:  int64(ver),
		Repo:     syntax.DID(repo),
		Space:    syntax.SpaceRef(space),
		Revision: syntax.TID(rev),
		Data:     [32]byte(digest),
	}
	if err := commit.validate(); err != nil {
		return nil, err
	}
	return commit, nil
}
