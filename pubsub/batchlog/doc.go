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
//   - EnableConsumerGroup durably enables a persistent, per-topic consumer
//     group. A new group starts at the first committed message still retained
//     when it is enabled and also receives every later commit. Sessions
//     opened with OpenConsumerSession let several workers of one group claim
//     different messages in parallel: a message has a single confirmable
//     delivery in the group at a time, abandoning a delivery or closing a
//     session returns it for redelivery, and a superseded (stale) delivery
//     can no longer acknowledge it. Acks are keyed by per-topic sequence, so
//     records that share a UUID are still confirmed independently, and
//     out-of-order acks complete exactly their own messages. All progress is
//     durable: after reopening, acknowledged messages are never redelivered
//     while unacknowledged ones can be claimed again. Different groups process
//     the topic independently.
//   - Compaction is group-aware: the physically reclaimed prefix can only be
//     the longest contiguous prefix that lies within the operator boundary and
//     has been acknowledged by every enabled group (offline groups included).
//     Once a group fills its acknowledgement gap, the next Compact releases
//     the additional space. Topics without an enabled group retain the
//     original retention semantics.
//   - Backup streams a self-contained copy of a running store fixed at one
//     commit point to a BackupSink (a FileBackupSink writes it to another
//     local directory/volume). The point is captured after the call starts and
//     before any destination byte is written: messages and consumer progress
//     in the bundle belong to that same point, uncommitted batches and
//     post-point activity never appear, reclaimed prefixes stay removed while
//     a merely configured (not yet compacted) boundary does not reclaim, and
//     unacknowledged in-flight deliveries become claimable again after
//     restore. A stalled destination blocks only the backup, never the live
//     store. Restore validates the whole bundle and then stages every file in
//     a hidden directory with atomic renames, so a crash mid-restore leaves no
//     half-restored store and the same backup can be retried; the restored
//     store is writable and continues the original dense numbering and
//     cross-topic batch semantics.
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
