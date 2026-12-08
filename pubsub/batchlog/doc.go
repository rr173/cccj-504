// Package batchlog provides a locally persistent, multi-topic atomic batch
// publish log built on top of Watermill's message.Message.
//
// It solves the inventory-transfer problem described by the Watermill
// GoChannel use case: an outbound and an inbound message belong to different
// topics and two independent Publish calls let a reader observe one half of
// the transfer before the other. A batchlog.Batch commits every entry across
// all of its topics at a single commit point, so a cross-topic snapshot either
// sees the whole batch or none of it.
//
// # Model
//
//   - Every Batch is assigned one monotonic global CommitSeq and, for each
//     topic it touches, a contiguous range of per-topic sequences.
//   - Message data is appended to a per-topic write-ahead log. Each topic can
//     be backed by its own Volume (for example a directory on a different local
//     disk/volume). A global commit WAL records the commit decision and the
//     per-topic sequence mapping; it is the linearization point of a batch.
//   - PublishBatch returns only after all per-topic data frames and the commit
//     frame are durably synced, so an acknowledged batch survives process
//     restart and is readable afterwards.
//   - OpenSnapshot returns an immutable, cross-topic read-only view fixed at
//     the latest committed point (or filtered to a requested set of topics).
//     Snapshots keep their own deep copies of the messages they expose, so
//     later publishes, retention advances and log compaction never change an
//     already opened snapshot.
//   - SetRetentionBoundary declares a per-topic processed prefix
//     (sequences <= boundary may be reclaimed); Compact rewrites the topic
//     log dropping exactly that committed prefix (and orphaned frames). New
//     snapshots no longer read the cleaned range; already open snapshots keep
//     reading their original content.
//
// The default Store also implements message.Publisher: Publish writes a
// single-topic batch (all messages of the call form one commit), so existing
// Watermill publisher code can persist through the same log. The gochannel
// package and its Publisher/Subscriber behavior are untouched.
//
// # Example
//
//	store, err := batchlog.Open(ctx, batchlog.Config{RootDir: "/var/lib/watermill-batch"})
//	if err != nil {
//	    log.Fatal(err)
//	}
//	defer store.Close()
//
//	err = store.PublishBatch(ctx, batchlog.Batch{Entries: []batchlog.Entry{
//	    {Topic: "inventory.outbound", Message: outMsg},
//	    {Topic: "inventory.inbound",  Message: inMsg},
//	}})
//
//	snap, err := store.OpenSnapshot(ctx)
//	defer snap.Close()
//	out, _ := snap.Read("inventory.outbound")
//	in, _ := snap.Read("inventory.inbound")
//
//	// Operations, per topic:
//	_ = store.SetRetentionBoundary(ctx, "inventory.outbound", 42)
//	_, _ = store.Compact(ctx, "inventory.outbound")
package batchlog

// (package documentation only)
