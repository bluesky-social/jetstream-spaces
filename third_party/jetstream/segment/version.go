package segment

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"math"
)

const (
	// FormatVersion1 is the original public-event segment format.
	FormatVersion1 uint16 = 1
	// FormatVersion2 adds space dictionaries, scope markers and uint16 paths.
	FormatVersion2 uint16 = 2
)

func normalizeFormatVersion(version uint16) (uint16, error) {
	if version == 0 {
		return FormatVersion1, nil
	}
	if version != FormatVersion1 && version != FormatVersion2 {
		return 0, fmt.Errorf("%w: %d", ErrUnsupportedFormatVersion, version)
	}
	return version, nil
}

// V1 starts with an event count capped at maxBlockEventsLimit. The impossible
// count escape makes v2 self-identifying even outside a sealed segment file.
const blockVersionEscape uint32 = math.MaxUint32

func blockBodyVersion(body []byte) (uint16, error) {
	if len(body) < 4 {
		return 0, errTruncatedBlock
	}
	if binary.LittleEndian.Uint32(body[:4]) != blockVersionEscape {
		return FormatVersion1, nil
	}
	if len(body) < 8 {
		return 0, errTruncatedBlock
	}
	version := binary.LittleEndian.Uint16(body[4:6])
	if version != FormatVersion2 {
		return 0, fmt.Errorf("%w: block version %d", ErrUnsupportedFormatVersion, version)
	}
	if binary.LittleEndian.Uint16(body[6:8]) != 0 {
		return 0, errTruncatedBlock
	}
	return version, nil
}

func fileFormatVersion(r io.ReaderAt) (uint16, error) {
	var prefix [14]byte
	if _, err := r.ReadAt(prefix[:], 0); err != nil {
		return 0, fmt.Errorf("segment: read format version: %w", err)
	}
	if !bytes.Equal(prefix[:4], segmentMagic) {
		return 0, fmt.Errorf("%w: bad magic %q", ErrCorruptSegment, prefix[:4])
	}
	return normalizeFormatVersion(binary.LittleEndian.Uint16(prefix[12:14]))
}

func decodeBlockCompressedVersionSized(frame []byte, expected uint16) ([]Event, int, error) {
	body, err := blockDecoder.DecodeAll(frame, nil)
	if err != nil {
		return nil, 0, fmt.Errorf("segment: zstd decompress: %w", err)
	}
	actual, err := blockBodyVersion(body)
	if err != nil {
		return nil, 0, err
	}
	if expected != 0 {
		if _, err := normalizeFormatVersion(expected); err != nil {
			return nil, 0, err
		}
		if actual != expected {
			return nil, 0, fmt.Errorf("%w: block version %d disagrees with segment version %d", ErrCorruptSegment, actual, expected)
		}
	}
	events, err := decodeBlock(body)
	return events, len(body), err
}

// BlockFrameVersion returns the self-identified format of a raw zstd frame.
// It bounds decompression just like DecodeBlockFrame. Callers that also need
// events should use DecodeBlockFrameVersion to avoid a second decompression.
func BlockFrameVersion(frame []byte) (uint16, error) {
	body, err := blockDecoder.DecodeAll(frame, nil)
	if err != nil {
		return 0, fmt.Errorf("segment: zstd decompress: %w", err)
	}
	return blockBodyVersion(body)
}

// DecodeBlockFrameVersion decodes a raw frame and rejects a format mismatch.
// expected=0 accepts either supported format. Returned fields alias a private
// decompressed buffer, as with DecodeBlockFrame.
func DecodeBlockFrameVersion(frame []byte, expected uint16) ([]Event, error) {
	events, _, err := decodeBlockCompressedVersionSized(frame, expected)
	return events, err
}

// EncodeBlockFrameVersion encodes a non-empty block using the selected format.
// version=0 preserves v1; unrepresentable fields fail rather than being lost.
func EncodeBlockFrameVersion(events []Event, version uint16) ([]byte, error) {
	frame, _, err := encodeBlockCompressedVersionSized(events, version)
	return frame, err
}
