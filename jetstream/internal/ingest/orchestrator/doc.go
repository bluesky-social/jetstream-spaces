// Package orchestrator drives an authenticated source through bootstrap,
// catch-up, and steady-state ingestion into the shared archive.
//
// The lifecycle phase remains durable across restarts. Bootstrap drains its
// writer before committing the merging phase. Catch-up drains its writer,
// compacts deletions, and reconciles the manifest before committing steady state.
// Even a steady-state restart runs catch-up and deletion recovery before it
// publishes the writer to live readers.
//
// Periodic compaction and authenticated scope purges share a rewrite lock.
// Segment fsync always precedes metadata that certifies durable progress.
package orchestrator
