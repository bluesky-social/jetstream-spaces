package segment

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"

	"github.com/cockroachdb/pebble/v2/vfs"
)

type RowDecision uint8

const (
	RowKeep RowDecision = iota
	RowDrop
)

type RewriteOptions struct {
	// FS is the filesystem used for segment I/O. Nil uses the host OS
	// filesystem.
	FS            vfs.FS
	CrashInjector CrashInjector
	// IOFaultInjector is a test-only seam consulted before every tmp-file
	// write, fsync, and the commit rename. Nil in production.
	IOFaultInjector IOFaultInjector
	CandidateDIDs   []string
}

type RewriteResult struct {
	Rewritten     bool
	RowsDropped   uint64
	BlocksTouched uint32
	NewChecksum   uint64
	Header        Header
}

func Rewrite(path string, decide func(*Event) RowDecision, opts RewriteOptions) (RewriteResult, error) {
	if path == "" {
		return RewriteResult{}, fmt.Errorf("%w: Rewrite path is required", ErrInvalidConfig)
	}
	if decide == nil {
		return RewriteResult{}, fmt.Errorf("%w: Rewrite decide is required", ErrInvalidConfig)
	}

	r, err := Open(ReaderConfig{Path: path, FS: opts.FS})
	if err != nil {
		return RewriteResult{}, err
	}
	defer func() { _ = r.Close() }()

	src := r.file
	header := r.Header()
	blocks := r.Blocks()
	if len(opts.CandidateDIDs) > 0 && !segmentBloomMayContainAny(r, opts.CandidateDIDs) {
		return RewriteResult{Header: header}, nil
	}

	type outBlock struct {
		frame []byte
		info  BlockInfo
	}
	outBlocks := make([]outBlock, 0, len(blocks))
	walk := blockWalkResult{
		formatVersion:      header.Version,
		uniqueDIDs:         map[string]struct{}{},
		collectionIDByName: map[string]uint32{},
	}

	var rowsDropped uint64
	var blocksTouched uint32
	nextOffset := uint64(ReservedHeaderBytes)
	for i, orig := range blocks {
		frame, err := readSealedFrame(src, orig)
		if err != nil {
			return RewriteResult{}, fmt.Errorf("segment: rewrite read block %d: %w", i, err)
		}
		events, uncompressedSize, err := decodeBlockCompressedVersionSized(frame, header.Version)
		if err != nil {
			return RewriteResult{}, fmt.Errorf("segment: rewrite decode block %d: %w", i, err)
		}
		if uint32(len(events)) != orig.EventCount || uint32(uncompressedSize) != orig.UncompressedSize {
			return RewriteResult{}, fmt.Errorf("%w: block %d count or size disagrees with decoded frame", ErrInvalidBlockIndex, i)
		}
		kept := events[:0]
		var droppedInBlock bool
		for j := range events {
			ev := &events[j]
			if decide(ev) == RowDrop {
				rowsDropped++
				droppedInBlock = true
				continue
			}
			kept = append(kept, *ev)
		}

		outFrame := frame
		outUncompressedSize := uncompressedSize
		if droppedInBlock {
			blocksTouched++
			if len(kept) == 0 {
				body := encodeEmptyBlockVersion(header.Version)
				outFrame = blockEncoder.EncodeAll(body, nil)
				outUncompressedSize = len(body)
			} else {
				outFrame, outUncompressedSize, err = encodeBlockCompressedVersionSized(kept, header.Version)
				if err != nil {
					return RewriteResult{}, fmt.Errorf("segment: rewrite encode block %d: %w", i, err)
				}
			}
		}

		info := BlockInfo{
			Offset:           nextOffset,
			CompressedSize:   uint32(len(outFrame)),
			UncompressedSize: uint32(outUncompressedSize),
			EventCount:       uint32(len(kept)),
			MinSeq:           orig.MinSeq,
			MaxSeq:           orig.MaxSeq,
			MinWitnessedAt:   orig.MinWitnessedAt,
			MaxWitnessedAt:   orig.MaxWitnessedAt,
		}
		nextOffset += uint64(8 + len(outFrame))
		outBlocks = append(outBlocks, outBlock{frame: outFrame, info: info})
		if err := accumulateRewriteBlock(&walk, kept); err != nil {
			return RewriteResult{}, err
		}
		walk.infos = append(walk.infos, info)
	}

	if rowsDropped == 0 {
		return RewriteResult{Header: header}, nil
	}

	tmp := path + ".tmp"
	if err := removeSegmentFile(opts.FS, tmp); err != nil && !isSegmentNotExist(err) {
		return RewriteResult{}, fmt.Errorf("segment: rewrite remove stale tmp: %w", err)
	}
	f, err := createSegmentFileExclusive(opts.FS, tmp)
	if err != nil {
		return RewriteResult{}, fmt.Errorf("segment: rewrite create tmp: %w", err)
	}
	success := false
	defer func() {
		if f != nil {
			_ = f.Close()
		}
		if !success {
			_ = removeSegmentFile(opts.FS, tmp)
		}
	}()

	if err := initializeNewSegment(f, Config{Path: tmp, FS: opts.FS, FormatVersion: header.Version, IOFaultInjector: opts.IOFaultInjector}); err != nil {
		return RewriteResult{}, err
	}
	writeOffset := int64(ReservedHeaderBytes)
	for _, b := range outBlocks {
		var lenBuf [8]byte
		binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(b.frame)))
		if err := beforeSegmentIO(opts.IOFaultInjector, tmp, IOOpWrite); err != nil {
			return RewriteResult{}, fmt.Errorf("segment: rewrite write frame len: %w", err)
		}
		if _, err := f.WriteAt(lenBuf[:], writeOffset); err != nil {
			return RewriteResult{}, fmt.Errorf("segment: rewrite write frame len: %w", err)
		}
		writeOffset += int64(len(lenBuf))
		if err := beforeSegmentIO(opts.IOFaultInjector, tmp, IOOpWrite); err != nil {
			return RewriteResult{}, fmt.Errorf("segment: rewrite write frame: %w", err)
		}
		if _, err := f.WriteAt(b.frame, writeOffset); err != nil {
			return RewriteResult{}, fmt.Errorf("segment: rewrite write frame: %w", err)
		}
		writeOffset += int64(len(b.frame))
	}

	footerOffset := int64(nextOffset)
	// The footer is rebuilt from the surviving rows, which right-sizes
	// the per-block blooms (issue #303): a rewrite of a legacy segment
	// sheds its oversized pre-#302 blooms, and dropped rows can lower
	// the surviving cardinality below the source's in any case.
	footerBytes, newHeader, err := buildFooter(walk, footerOffset)
	if err != nil {
		return RewriteResult{}, err
	}
	newHeader.MinSeq = header.MinSeq
	newHeader.MaxSeq = header.MaxSeq
	newHeader.MinWitnessedAt = header.MinWitnessedAt
	newHeader.MaxWitnessedAt = header.MaxWitnessedAt

	headerBytes := encodeHeader(newHeader)
	checksum := xxh3HeaderFooter(headerBytes, footerBytes)
	newHeader.Checksum = checksum
	binary.LittleEndian.PutUint64(headerBytes[4:12], checksum)

	if err := beforeSegmentIO(opts.IOFaultInjector, tmp, IOOpWrite); err != nil {
		return RewriteResult{}, fmt.Errorf("segment: rewrite write footer: %w", err)
	}
	if _, err := f.WriteAt(footerBytes, footerOffset); err != nil {
		return RewriteResult{}, fmt.Errorf("segment: rewrite write footer: %w", err)
	}
	if err := beforeSegmentIO(opts.IOFaultInjector, tmp, IOOpWrite); err != nil {
		return RewriteResult{}, fmt.Errorf("segment: rewrite write header: %w", err)
	}
	if _, err := f.WriteAt(headerBytes, 0); err != nil {
		return RewriteResult{}, fmt.Errorf("segment: rewrite write header: %w", err)
	}
	if err := simulateRewriteCrash(opts, CrashPointRewriteTempWritten); err != nil {
		return RewriteResult{}, err
	}
	if err := beforeSegmentIO(opts.IOFaultInjector, tmp, IOOpSync); err != nil {
		return RewriteResult{}, fmt.Errorf("segment: rewrite fsync tmp: %w", err)
	}
	if err := syncSegmentFile(opts.FS, f); err != nil {
		return RewriteResult{}, fmt.Errorf("segment: rewrite fsync tmp: %w", err)
	}
	if err := simulateRewriteCrash(opts, CrashPointRewriteTempSynced); err != nil {
		return RewriteResult{}, err
	}
	if err := f.Close(); err != nil {
		return RewriteResult{}, fmt.Errorf("segment: rewrite close tmp: %w", err)
	}
	f = nil
	if err := beforeSegmentIO(opts.IOFaultInjector, path, IOOpRename); err != nil {
		return RewriteResult{}, fmt.Errorf("segment: rewrite rename: %w", err)
	}
	if err := renameSegmentFile(opts.FS, tmp, path); err != nil {
		return RewriteResult{}, fmt.Errorf("segment: rewrite rename: %w", err)
	}
	if err := simulateRewriteCrash(opts, CrashPointRewriteRenamed); err != nil {
		return RewriteResult{}, err
	}
	if err := syncParentDirFS(opts.FS, path, opts.IOFaultInjector); err != nil {
		return RewriteResult{}, err
	}
	if err := simulateRewriteCrash(opts, CrashPointRewriteDirSynced); err != nil {
		return RewriteResult{}, err
	}
	success = true

	return RewriteResult{
		Rewritten:     true,
		RowsDropped:   rowsDropped,
		BlocksTouched: blocksTouched,
		NewChecksum:   checksum,
		Header:        newHeader,
	}, nil
}

func segmentBloomMayContainAny(r *Reader, dids []string) bool {
	// Scope-wide markers intentionally have no author DID. Never let a DID
	// bloom turn pruning into loss of a lifecycle statement.
	if r.HasScopeMarkers() {
		return true
	}
	bloom := r.SegmentBloom()
	if bloom == nil {
		return true
	}
	for _, did := range dids {
		if did != "" && bloom.TestString(did) {
			return true
		}
	}
	return false
}

func simulateRewriteCrash(opts RewriteOptions, point string) error {
	if opts.CrashInjector == nil {
		return nil
	}
	return opts.CrashInjector.SimulateCrash(context.Background(), point)
}

func readSealedFrame(f io.ReaderAt, b BlockInfo) ([]byte, error) {
	frame := make([]byte, b.CompressedSize)
	if _, err := f.ReadAt(frame, int64(b.Offset)+8); err != nil {
		return nil, err
	}
	return frame, nil
}

func accumulateRewriteBlock(walk *blockWalkResult, events []Event) error {
	blockDIDs := map[string]struct{}{}
	blockCollections := map[uint32]struct{}{}
	for i := range events {
		ev := &events[i]
		if ev.DID != "" {
			if _, ok := walk.uniqueDIDs[ev.DID]; !ok {
				did := string([]byte(ev.DID))
				walk.uniqueDIDs[did] = struct{}{}
				blockDIDs[did] = struct{}{}
			} else if _, ok := blockDIDs[ev.DID]; !ok {
				blockDIDs[string([]byte(ev.DID))] = struct{}{}
			}
		}
		if err := walk.indexEventCollection(ev, blockCollections); err != nil {
			return err
		}
	}
	ids := make([]uint32, 0, len(blockCollections))
	for id := range blockCollections {
		ids = append(ids, id)
	}
	sortUint32(ids)
	walk.perBlockDIDs = append(walk.perBlockDIDs, blockDIDs)
	walk.perBlockCollections = append(walk.perBlockCollections, ids)
	walk.totalEventCount += uint32(len(events))
	return nil
}
