package spaces

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json/jsontext"
	"fmt"
	"io"
	"strconv"

	"github.com/bluesky-social/indigo/atproto/atdata"
	"github.com/ipfs/go-cid"
	"github.com/multiformats/go-multihash"
)

const maxRecordJSONDepth = 64

func parseRecordCID(value string) (cid.Cid, error) {
	c, err := cid.Decode(value)
	if err != nil {
		return cid.Undef, fmt.Errorf("invalid record CID: %w", err)
	}
	if err := validateRecordCID(c); err != nil {
		return cid.Undef, err
	}
	return c, nil
}

func validateRecordCID(c cid.Cid) error {
	return validateCIDProfile(c, cid.DagCBOR)
}

func validateBlobCID(c cid.Cid) error {
	return validateCIDProfile(c, cid.Raw)
}

func validateCIDProfile(c cid.Cid, codec uint64) error {
	if !c.Defined() {
		return fmt.Errorf("undefined Spaces CID")
	}
	prefix := c.Prefix()
	if prefix.Version != 1 || prefix.Codec != codec || prefix.MhType != multihash.SHA2_256 || prefix.MhLength != 32 {
		return fmt.Errorf("spaces CID requires CIDv1 codec 0x%x and SHA-256 with a 32-byte digest", codec)
	}
	return nil
}

func verifyBlockIntegrity(data []byte, expected cid.Cid) error {
	if err := validateRecordCID(expected); err != nil {
		return err
	}
	actual, err := expected.Prefix().Sum(data)
	if err != nil {
		return err
	}
	if !actual.Equals(expected) {
		return fmt.Errorf("spaces block CID integrity mismatch: %s", expected)
	}
	return nil
}

// VerifyRecord checks a record's CIDv1/DAG-CBOR/SHA-256 profile, content digest,
// and canonical atproto data-model encoding. It does not check a Lexicon schema
// or establish that the record belongs to a particular repo; VerifyRepo binds
// the complete record set to an authenticated commit.
func VerifyRecord(data []byte, expected cid.Cid) error {
	if err := verifyBlockIntegrity(data, expected); err != nil {
		return err
	}
	return validateRecordData(data)
}

func validateRecordData(data []byte) error {
	obj, err := atdata.UnmarshalCBOR(data)
	if err != nil {
		return fmt.Errorf("invalid Spaces record data: %w", err)
	}
	canonical, err := atdata.MarshalCBOR(obj)
	if err != nil {
		return err
	}
	if !bytes.Equal(data, canonical) {
		return fmt.Errorf("spaces record is not canonical DAG-CBOR")
	}
	return nil
}

// decodeRecordJSON decodes an atproto record JSON object using Go 1.27's
// encoding/json/jsontext, preserving full 64-bit integer precision and rejecting
// duplicate object keys, invalid UTF-8, floats, fractional integer syntax, and
// trailing tokens.
func decodeRecordJSON(raw []byte) (map[string]any, error) {
	if len(raw) > atdata.MAX_JSON_RECORD_SIZE {
		return nil, fmt.Errorf("exceeded max JSON record size: %d", len(raw))
	}
	dec := jsontext.NewDecoder(bytes.NewReader(raw))
	val, err := decodeRecordJSONValue(dec, 0)
	if err != nil {
		return nil, err
	}
	if _, err := dec.ReadToken(); err != io.EOF {
		return nil, fmt.Errorf("trailing data after record JSON")
	}
	obj, ok := val.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("top-level record must be a JSON object")
	}
	return obj, nil
}

func decodeRecordJSONValue(dec *jsontext.Decoder, depth int) (any, error) {
	if depth > maxRecordJSONDepth {
		return nil, fmt.Errorf("record JSON exceeds maximum nesting depth")
	}
	tok, err := dec.ReadToken()
	if err != nil {
		return nil, err
	}
	switch tok.Kind() {
	case 'n':
		return nil, nil
	case 't':
		return true, nil
	case 'f':
		return false, nil
	case '"':
		s := tok.String()
		if len(s) > atdata.MAX_RECORD_STRING_LEN {
			return nil, fmt.Errorf("record string too long: %d", len(s))
		}
		return s, nil
	case '0':
		n, err := strconv.ParseInt(tok.String(), 10, 64)
		if err != nil {
			return nil, fmt.Errorf("record number is not a valid int64: %w", err)
		}
		return n, nil
	case '[':
		var arr []any
		for dec.PeekKind() != ']' {
			if len(arr) >= atdata.MAX_CBOR_CONTAINER_LEN {
				return nil, fmt.Errorf("record array too long")
			}
			elem, err := decodeRecordJSONValue(dec, depth+1)
			if err != nil {
				return nil, err
			}
			arr = append(arr, elem)
		}
		if _, err := dec.ReadToken(); err != nil {
			return nil, err
		}
		if arr == nil {
			return []any{}, nil
		}
		return arr, nil
	case '{':
		obj := make(map[string]any)
		for dec.PeekKind() != '}' {
			if len(obj) >= atdata.MAX_CBOR_CONTAINER_LEN {
				return nil, fmt.Errorf("record object has too many fields")
			}
			keyTok, err := dec.ReadToken()
			if err != nil {
				return nil, err
			}
			key := keyTok.String()
			if len(key) > atdata.MAX_OBJECT_KEY_LEN {
				return nil, fmt.Errorf("record object key too long: %d", len(key))
			}
			val, err := decodeRecordJSONValue(dec, depth+1)
			if err != nil {
				return nil, err
			}
			obj[key] = val
		}
		if _, err := dec.ReadToken(); err != nil {
			return nil, err
		}
		return normalizeRecordJSONObject(obj)
	default:
		return nil, fmt.Errorf("unexpected JSON token %q", tok.Kind())
	}
}

func normalizeRecordJSONObject(obj map[string]any) (any, error) {
	if rawLink, ok := obj["$link"]; ok {
		if len(obj) != 1 {
			return nil, fmt.Errorf("$link object must have a single field")
		}
		s, ok := rawLink.(string)
		if !ok {
			return nil, fmt.Errorf("$link must be a string")
		}
		c, err := cid.Decode(s)
		if err != nil || !c.Defined() {
			return nil, fmt.Errorf("invalid $link CID")
		}
		return atdata.CIDLink(c), nil
	}
	if rawBytes, ok := obj["$bytes"]; ok {
		if len(obj) != 1 {
			return nil, fmt.Errorf("$bytes object must have a single field")
		}
		s, ok := rawBytes.(string)
		if !ok {
			return nil, fmt.Errorf("$bytes must be a string")
		}
		b, err := base64.RawStdEncoding.Strict().DecodeString(s)
		if err != nil {
			return nil, fmt.Errorf("invalid $bytes encoding: %w", err)
		}
		return atdata.Bytes(b), nil
	}
	if rawType, ok := obj["$type"]; ok {
		typ, ok := rawType.(string)
		if !ok || typ == "" {
			return nil, fmt.Errorf("$type field must be a non-empty string")
		}
		if typ == "blob" {
			return normalizeRecordJSONBlob(obj)
		}
	}
	if len(obj) == 2 {
		if mimeType, ok := obj["mimeType"].(string); ok {
			if rawCID, ok := obj["cid"].(string); ok {
				c, err := cid.Decode(rawCID)
				if err != nil || !c.Defined() {
					return nil, fmt.Errorf("invalid legacy blob cid")
				}
				return atdata.Blob{Size: -1, MimeType: mimeType, Ref: atdata.CIDLink(c)}, nil
			}
		}
	}
	return obj, nil
}

func normalizeRecordJSONBlob(obj map[string]any) (atdata.Blob, error) {
	if len(obj) != 4 {
		return atdata.Blob{}, fmt.Errorf("blob must have 4 fields")
	}
	size, ok := obj["size"].(int64)
	if !ok || size < 0 {
		return atdata.Blob{}, fmt.Errorf("blob size must be a non-negative integer")
	}
	mimeType, ok := obj["mimeType"].(string)
	if !ok {
		return atdata.Blob{}, fmt.Errorf("blob mimeType must be a string")
	}
	ref, ok := obj["ref"].(atdata.CIDLink)
	if !ok {
		return atdata.Blob{}, fmt.Errorf("blob ref must be a $link object")
	}
	return atdata.Blob{Size: size, MimeType: mimeType, Ref: ref}, nil
}

type contextReader struct {
	ctx    context.Context
	reader io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := r.reader.Read(p)
	if canceled := r.ctx.Err(); canceled != nil {
		return n, canceled
	}
	return n, err
}
