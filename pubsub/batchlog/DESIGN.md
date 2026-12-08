# batchlog — design notes

`batchlog` is a locally persistent, multi-topic atomic batch publish log for
Watermill (`message.Message`). It is the feature requested by the
inventory-transfer scenario: an outbound and an inbound message live on two
topics and must appear atomically to readers, while each topic's data may live
on an independent local volume.

## Commit protocol

A `Batch` is a list of `Entry{Topic, Message}`. Entries are grouped by topic
(preserving order) and topics are processed in sorted order.

1. **Prepare phase (per topic, independent).** For every topic in the batch,
   the messages are encoded (Watermill UUID, sorted metadata, binary payload)
   into one framed `framePrepare` record and appended + `fsync`ed to that
   topic's `Volume` log. Each topic has its own `topicState.writeMu` and its
   own `Volume`, so a blocked write on one volume only blocks that batch's
   append for that topic; other topics proceed on their own locks and disks.
2. **Commit phase (single global linearization point).** Under
   `Store.commitMu`, the batch receives one dense global `CommitSeq` and each
   topic part receives a dense contiguous per-topic sequence range
   (`SeqStart..SeqEnd`, in commit order). The `frameCommit` record
   (`commitSeq`, `batchID`, per-topic ranges) is appended + `fsync`ed to the
   global commit WAL (`<root>/commit.wal` by default). Only after that write
   succeeds are the in-memory committed map/list and the atomic `point`
   published. `PublishBatch` returns after this; the batch is now durable and
   readable.

The commit WAL is small metadata (no payloads); message bytes live only in the
per-topic logs. The commit record is the atomic decision: a batch with no
complete commit record is never visible, even if its prepare frames are on
disk.

## Visibility and snapshots

`OpenSnapshot` / `OpenSnapshotTopics` / `OpenSnapshotAt` build an immutable
read view at a committed `point`: for each topic they copy the committed index
entries with `commitSeq <= point`, sorted by per-topic `topicSeq`, and
**deep-copy** every message (independent payload and metadata). Snapshots hold
these copies for their lifetime, so concurrent commits, compaction and
retention advances cannot change an open snapshot. Multiple snapshots coexist
at different points. `Snapshot.Read` returns fresh clones; `ReadChannel`
streams them in order.

Because per-topic sequences are assigned in the same global commit order, a
single topic is always read in commit order. A snapshot at point `p` sees a
committed batch's parts in every topic (the `point` advances only after all
parts are published), giving cross-topic all-or-nothing visibility.

## Retention and compaction

- `SetRetentionBoundary(topic, seq)` durably stores `throughSeq` in the
  topic volume's `retention.meta` (atomic temp+rename+dir fsync) and updates
  the in-memory boundary. Boundaries are per topic and therefore per volume.
- `Compact(topic)` rewrites the topic log through `Volume.Rewrite` (temp file,
  fsync, atomic rename, directory fsync). Frames are filtered:
  - committed prepare frames whose whole part is `<= reclaim` are dropped;
  - a part cut by the floor is re-encoded as canonical `frameTopicRecords`
    carrying explicit per-topic sequences for the retained entries;
  - untouched frames are copied byte-for-byte;
  - prepare frames of batches without a commit record (live in-flight batches
    during runtime compaction) are carried verbatim.
- The reclaim floor is clamped to the topic's durable commit watermark so a
  reservation for a not-yet-durable commit can never be reclaimed. The live
  index is pruned to the same floor under `indexMu`. New snapshots therefore
  skip cleaned ranges; already open snapshots keep their private copies.

## Crash recovery

`Open` replays the commit WAL first (framed records with magic, length and
CRC-32). A torn/partial tail (short header, length past EOF, or CRC mismatch)
stops the scan and is removed by rewriting the log with only intact frames.
Each topic log is then scanned: committed prepare frames are mapped to their
sequence ranges via the commit records; canonical compaction frames are used
directly; uncommitted/orphan prepare frames and the retention prefix are
dropped while rewriting the log. The per-topic cursor is rebuilt from commit
records so sequence numbering stays dense. Retention boundaries are reloaded
and enforced. After recovery the store is immediately usable for reads and
writes; the subprocess test (`TestCrashSubprocessTornTopicFrame`) verifies a
hard process exit followed by a torn topic frame.

## Volumes and fault injection

`Volume` is the storage seam: `OSVolume` implements it with regular files on a
directory (each `Config.TopicDirs[topic]` or `Config.Volumes[topic]` may point
at a different local mount; the default is
`<root>/topics/<encoded-topic>/log.wal`). Tests wrap an `OSVolume` to block
`Append` on a gate (`stallVolume` in `stall_test.go`), reproducing a stalled
disk write on exactly one topic while 100 sequential publishes + snapshot
reads and inventory compaction complete on a healthy volume.

## Concurrency lock order

- per-topic `writeMu` serializes appends/rewrites;
- per-topic `indexMu` (RWMutex) guards cursor/boundary/index and is never held
  across disk I/O except during single-threaded recovery;
- `Store.commitMu` serializes commit assignment and the commit WAL append;
- `Store.committedMu` guards the committed map/list;
- `Store.topicsMu` guards the topic registry;
- `Store.point` / snapshot counters / closed flag are atomic.

No lock is ever acquired in a cyclic order, and a stalled volume holds only
its own topic's `writeMu` (plus the volume's internal mutex), never a global
lock needed by other topics.

## Tests

`go test -race ./pubsub/batchlog/` covers:

- UUID/metadata/payload preservation through batch publish, snapshots and
  restart (`batchlog_test.go`, `recovery_test.go`);
- snapshot point pinning, explicit points and multi-snapshot concurrency;
- per-topic compaction prefix removal, open-snapshot survival, independent
  boundaries and the watermark clamp (`compaction_test.go`);
- partial commit/topic WAL tails, orphan prepare frames, hard-exit subprocess
  crash and retention persistence across reopen (`recovery_*_test.go`);
- the exact stalled-volume scenario with 100 inventory publishes/reads and
  compaction, no half transfer, release and continued operation
  (`stall_test.go`);
- concurrent commits + snapshots + compaction with post-restart exact
  retained-suffix verification (`concurrency_test.go`).
