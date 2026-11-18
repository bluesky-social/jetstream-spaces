package jetstreamspaces

import (
	"encoding/binary"
	"errors"

	"github.com/bluesky-social/indigo/atproto/syntax"
)

// A versioned binary head stores the LtHash lanes verbatim, not as 2048 JSON
// numbers. Credentials and proofs never enter durable source metadata.
func marshalRepoHead(head repoHead) []byte {
	value := make([]byte, 1+2+len(head.Author)+2+len(head.Rev)+32+2048+8)
	value[0] = 1
	binary.BigEndian.PutUint16(value[1:], uint16(len(head.Author)))
	position := 3
	position += copy(value[position:], head.Author.String())
	binary.BigEndian.PutUint16(value[position:], uint16(len(head.Rev)))
	position += 2
	position += copy(value[position:], head.Rev)
	position += copy(value[position:], head.Hash[:])
	position += copy(value[position:], head.Lanes[:])
	binary.BigEndian.PutUint64(value[position:], head.Epoch)
	return value
}

func unmarshalRepoHead(value []byte) (repoHead, error) {
	var head repoHead
	if len(value) < 3 || value[0] != 1 {
		return head, errors.New("invalid binary repo head version")
	}
	authorLength := int(binary.BigEndian.Uint16(value[1:]))
	position := 3 + authorLength
	if position+2 > len(value) {
		return head, errors.New("truncated binary repo author")
	}
	author, err := syntax.ParseDID(string(value[3:position]))
	if err != nil {
		return head, err
	}
	revisionLength := int(binary.BigEndian.Uint16(value[position:]))
	position += 2
	if position+revisionLength+32+2048+8 != len(value) {
		return head, errors.New("invalid binary repo head length")
	}
	revision, err := syntax.ParseTID(string(value[position : position+revisionLength]))
	if err != nil {
		return head, err
	}
	position += revisionLength
	head.Author, head.Rev = author, revision.String()
	position += copy(head.Hash[:], value[position:position+32])
	position += copy(head.Lanes[:], value[position:position+2048])
	head.Epoch = binary.BigEndian.Uint64(value[position:])
	return head, nil
}
