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
    during runtime compaction) are carried verbatim;
  - consumer group event frames (`frameGroupEnable`/`frameGroupAck`) are
    dropped and replaced by one self-describing `frameGroupState` frame per
    enabled group, so group metadata stays compact no matter how many acks
    accumulated.
- The reclaim floor is the operator boundary clamped twice: to the topic's
  durable commit watermark so a reservation for a not-yet-durable commit can
  never be reclaimed, and to every enabled consumer group's acknowledged safe
  prefix so a message still owed by any group (including an offline one) is
  never removed. The live index is pruned to the same floor under `indexMu`.
  New snapshots therefore skip cleaned ranges; already open snapshots keep
  their private copies. When the acknowledgement gap that blocked a reclaim
  is filled, the next `Compact` releases the additional prefix up to the new
  minimum group watermark.

## Consumer groups

Persistent, per-topic consumer groups give workers durable processing
progress on top of the same local log.

- `EnableConsumerGroup(topic, group)` appends a durable `frameGroupEnable`
  record to the topic log under the topic's `writeMu`, so enabling is strictly
  ordered against compaction. The group's `StartSeq` is `floor+1`: the first
  committed message still retained at enable time; every later commit is
  delivered as well. A group created before any message exists simply waits
  for the first commit. Group names are per topic and independent across
  topics; distinct groups each process the whole topic separately.
- `OpenConsumerSession` returns a worker handle. Delivery leases are purely
  in-memory: `Claim` reserves the lowest sequence the group is responsible for
  that is neither acknowledged nor currently delivered to another session of
  the group, so each message has at most one confirmable delivery within the
  group at any time. Blocked `Claim` calls park on a per-topic condition
  variable and are woken by new commits, acks, abandons and shutdown.
- Acknowledgement is keyed by per-topic sequence (never by message UUID, so
  duplicate UUIDs are independent messages) and written as one complete,
  CRC-framed `frameGroupAck` that is fsynced before `Ack` returns. Acks may
  arrive out of order: each completes exactly its own message, and the
  group's contiguous `watermark` only advances across filled gaps; higher
  out-of-order acks are kept in a durable `pending` set. Reopen rebuilds the
  watermark and pending set from the event stream, so completed acks never
  redeliver while unacked deliveries are reclaimable by any session.
- `Abandon` and `Close` release leases back to the group. Every redelivery
  gets a new monotonic in-process epoch; a stale delivery fails with
  `ErrDeliveryInvalid` and cannot confirm the message on behalf of the worker
  that now owns it. An ack that is mid-append pins the lease (`acking`
  counter): a racing abandon/close waits for the durable write, so a
  successfully persisted ack is never released as if it had failed.
- Crash semantics follow the frame format: if a process exits while an ack
  frame is only partially written, the torn tail is detected by the magic/CRC
  scan and discarded on reopen. Earlier complete ack frames keep their
  progress, the partially written ack never applies (the message stays
  redeliverable), and the group watermark still blocks reclamation of every
  message the group owes. Reclaimed messages never resurrect because their
  bytes and index entries are physically gone.
- Topics without any enabled group keep the original retention behavior
  unchanged; existing logs open directly with no migration.


## Crash recovery

`Open` replays the commit WAL first (framed records with magic, length and
CRC-32). A torn/partial tail (short header, length past EOF, or CRC mismatch)
stops the scan and is removed by rewriting the log with only intact frames.
Each topic log is then scanned in two passes: consumer group events rebuild
every group's start sequence, ack watermark and out-of-order pending set so
the group-aware reclaim floor is known before any message frame is filtered;
committed prepare frames are then mapped to their sequence ranges via the
commit records, canonical compaction frames are used directly, uncommitted/orphan
prepare frames and everything at or below the reclaim floor (operator boundary
clamped by all enabled groups) are dropped while rewriting the log, and the
group event stream is replaced by one compact `frameGroupState` per group. The
per-topic cursor is rebuilt from commit records so sequence numbering stays
dense. Retention boundaries are reloaded and enforced. After recovery the
store is immediately usable for reads and writes; the subprocess tests
(`TestCrashSubprocessTornTopicFrame`, `TestCrashSubprocessTornGroupAck`)
verify a hard process exit followed by a torn topic or ack frame.

## Volumes and fault injection

`Volume` is the storage seam: `OSVolume` implements it with regular files on a
directory (each `Config.TopicDirs[topic]` or `Config.Volumes[topic]` may point
at a different local mount; the default is
`<root>/topics/<encoded-topic>/log.wal`). Tests wrap an `OSVolume` to block
`Append` on a gate (`stallVolume` in `stall_test.go`), reproducing a stalled
disk write on exactly one topic while 100 sequential publishes + snapshot
reads and inventory compaction complete on a healthy volume.

## Backup and restore

A running store can emit a self-contained backup (`Store.Backup`) that an
operator restores into an empty directory (`Restore`) without the original
store or any of the original topic volumes.

- **Point capture.** `Backup` first reads the current durable `point` under
  `commitMu`, before touching the destination. Every blob it later writes is
  filtered to that point: commit frames with `seq <= point`, message frames
  whose batch is committed at or below the point, and one compact
  `frameGroupState` per enabled group captured under that topic's `groupMu`.
  In-flight (unacknowledged) deliveries are in-memory leases and are by
  definition not durable state, so they are not copied; after restore those
  messages are claimable again. The operator retention boundary and the
  physical reclaim floor are captured separately, so a boundary configured
  past messages that no compaction has removed never makes those messages look
  reclaimed.
- **No lock across destination I/O.** All source scans and the point snapshot
  complete first; the captured bytes are then streamed to a `BackupSink`. The
  default `FileBackupSink` writes a backup directory on another local volume
  (temp file + fsync + atomic rename per file). If the destination admits its
  first bytes and then stalls, the backup goroutine blocks in the sink while
  the store keeps publishing, snapshot-reading, acknowledging and compacting
  on its own volumes; releasing the sink lets the same backup finish. A
  `BackupSink` is an interface precisely so tests can wrap it with such a
  gate.
- **Bundle layout.** `commit.wal.backup` (point-filtered commit frames),
  `topics/<encoded-topic>/log.wal.backup` (message frames plus compact group
  state), `.../retention.meta` (operator boundary), `.../floor.meta`
  (physical reclaim floor), and finally `manifest`, one WBL1-framed
  `frameBackupManifest` naming the point and every topic. The manifest is the
  completion marker: a directory without it is rejected by `Restore`, so a
  failed or interrupted backup can never be mistaken for a whole one.
- **Restore is staged and atomic.** `Restore` validates the manifest and
  every blob (frame CRCs, dense commit sequences 1..point, no prepare frame
  without a commit record, floor sidecar matching the manifest) before writing
  anything to the target. Files are materialized in a hidden
  `.restore-stage-*` directory and renamed into the empty root only after all
  of them are fsynced; a `.restore-complete` marker is installed last. A
  process exit mid-restore leaves only staging/partial files, which the next
  attempt cleans up, so retrying the same backup into the same target always
  works. A target containing the marker or any foreign entry is refused.
- **Recovery on the restored store.** The staged files use the ordinary live
  layout (`commit.wal`, `topics/.../log.wal`, `retention.meta`,
  `floor.meta`), so `Restore` finishes by running the standard `Open`
  recovery. Recovery now keys its reclaim filter off the physical floor
  (`floor.meta`, falling back to the boundary only for logs that predate the
  sidecar): re-opening a store whose boundary is ahead of its last compaction
  no longer drops bytes that are still in the log. Every successful compaction
  and every recovery rewrite persists the new floor.
- **Disaster after restore.** The restored store is a normal writable store
  with dense global/per-topic numbering continuing past the backup point. If
  the process exits while a later cross-topic commit has only partial WAL
  bytes, ordinary torn-tail recovery keeps the backup state plus every batch
  whose commit record made it durable; the torn batch is invisible on every
  topic and its sequences are never reserved.


## Concurrency lock order

- per-topic `writeMu` serializes appends/rewrites;
- per-topic `indexMu` (RWMutex) guards cursor/boundary/floor/index and is
  never held across disk I/O except during single-threaded recovery;
- per-topic `groupMu` guards the consumer group registry and all group
  delivery/ack bookkeeping; the blocking `Claim` condition variable is built
  on it. The only allowed order involving both group and write locks is
  `groupMu -> writeMu` (an ack validates under `groupMu`, then appends under
  `writeMu`; compaction/enable take `writeMu` first and only briefly acquire
  `groupMu` to snapshot group state, never while waiting on I/O);
- `Store.commitMu` serializes commit assignment and the commit WAL append;
- `Store.committedMu` guards the committed map/list;
- `Store.topicsMu` guards the topic registry;
- `Store.point` / snapshot counters / closed flag are atomic.

No lock is ever acquired in a cyclic order, and a stalled volume holds only
its own topic's `writeMu` (plus the volume's internal mutex), never a global
lock needed by other topics. Workers can keep claiming while a compaction
runs because claims take only `groupMu`/`indexMu`, never `writeMu`.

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
  retained-suffix verification (`concurrency_test.go`);
- consumer group start sequences, out-of-order acks, duplicate-UUID
  independence, parallel sessions with exclusive deliveries, stale-delivery
  fencing, abandon/session-close redelivery, independent groups, blocked-claim
  wake-up and context cancellation, group/compaction linearization and the
  all-groups-acknowledged reclaim prefix including offline groups
  (`consumer_test.go`);
- torn ack-frame recovery in-process and across a hard subprocess exit,
  group-state codec round trips, and cross-restart protection of messages a
  group still owes (`consumer_internal_test.go`, `consumer_recovery_test.go`);
- 8 workers claiming/acking with abandons under continuous compaction plus a
  two-group interleaving/restart stress run, both under `-race`
  (`consumer_concurrency_test.go`);
- point-fixed backup/restore of a running store with cross-topic batches,
  compaction, out-of-order acks and in-flight deliveries; point-in-time
  exclusion of later publishes/acks/boundaries; a destination that stalls after
  its first bytes while the source keeps publishing, reading, acking and
  compacting; failed-backup rejection and retry; custom-volume independence;
  concurrent-load backups; and the boundary-vs-floor distinction
  (`backup_test.go`);
- hard-exit subprocess crashes during staged restore (retry into the same
  target), a partial cross-topic commit after restore (torn WAL recovery keeps
  only returned batches) and corrupt-blob rejection before the target is
  touched (`backup_internal_test.go`).
