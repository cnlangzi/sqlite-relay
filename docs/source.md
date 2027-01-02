# Source

The source is the primary end of a relay. It holds the primary database, it
captures the committed transactions of the write-ahead log, it keeps them in a
local spool and it pushes the segments of the spool to the peers.

The source never waits for the peers. A business transaction does not wait
for the network, for the capture acknowledgement or for the peer
acknowledgement. When the spool is full the capture stands still, the
increments are not lost and the business keeps writing.

## The two sides of a relay

A committed transaction is never lost: it is either in the spool or it is
already checkpointed into the primary database. The space of the write-ahead
log is reused only after the spool has taken the increments.

A relay has two sides that share one stream of segments.

The **primary side** runs the driver, the spool and the source runtime. It
holds the primary database and the spool of its increments. The driver reads
the committed transactions out of the write-ahead log, the runtime writes
them into the spool and the protocol server pushes the published segments to
the peers.

The **backup side** runs the backup runtime. It holds the backup database,
a plain SQLite file that is a copy of the primary database. It applies the
segments of the stream into that file and it acknowledges the sequence number
it applied. The backup side is described in [docs/backup.md](backup.md).

The primary side serves every peer that connects. A cold backup and a
read-only replica consume the same stream: each of them has its own
acknowledgement and each of them resumes at the sequence number it applied.
The replica is described in [docs/slave.md](slave.md).

The two sides share the sequence number and the epoch of the stream.

- The **sequence number** is a number the spool hands out. It counts the
  transactions of the stream, it survives a restart of the source and it is
  the unit of both acknowledgements. On the primary side the sequence number
  names a transaction of the spool, on the peer side it names a transaction
  that is applied and persisted in the database of the peer.
- The **epoch** is the generation of the stream. The source raises it when the
  stream is reset, and the peer adopts the epoch of the baseline it
  installed. The two sides only compare sequence numbers of the same epoch:
  the source refuses a peer that belongs to another generation of the stream
  and it answers with a `ResyncRequired`.

The relay speaks the language of replication: the spool is the binlog of the
primary side, the capture acknowledgement is the write into the binlog, the
acknowledgement of a peer is the executed position of a replica, the epoch is
the generation of the stream and giving the stream up is a full
resynchronization.

A peer that is paused holds its database for the business. The
source keeps capturing the increments of the primary database while the
peer is paused, it keeps the segments in the spool and it does not push
them. The database of the peer is not written while the peer is paused, not by
the relay and not by a restart of the relay. The two sides of a paused relay
are described in [the pause and the resume](backup.md#the-pause-and-the-resume)
of the backup documentation.

## The configuration

```go
cfg := source.Config{
	Driver:      drv,
	Spool:       spool.Config{Root: "/var/lib/relay/spool"},
	Protocol:    protocol.Config{TokenFile: "/etc/relay/token", DatabaseID: "app.db", StreamID: 1},
	SnapshotDir: "/var/lib/relay/snapshots",
}
p, err := source.Open(ctx, cfg)
```

| Field | Meaning |
|---|---|
| `Driver` | the driver of the primary database, opened by the application |
| `Spool` | the settings of the local spool, the runtime opens the spool |
| `Protocol` | the settings of the connection to the peers |
| `SnapshotDir` | the directory the snapshots are written into |
| `ScanInterval` | the interval of the periodic scan, one second by default |
| `GCInterval` | the interval of the poll of the acknowledgements of the peers, five seconds by default |

The application opens the driver and it closes it. The runtime opens the
spool and it closes the spool: the name of the database of the spool is taken
from the protocol configuration.

The limit of the spool has to be the bigger one: the spool holds the
increments the peers did not acknowledge and the write-ahead log of the
primary database holds the frames of the generation of the log that is alive.
The two live on different disks and the runtime refuses a configuration whose
limits contradict each other.

`Run` serves the listener of the peers and it starts the capture and the
collection of the segments. The listener is created by the application: the
protocol does not support an encrypted connection, an application that needs
one wraps the listener itself.

```go
ln, err := net.Listen("tcp", "127.0.0.1:9000")
if err != nil {
	return err
}
if err := p.Run(ctx, ln); err != nil {
	return err
}
```

## The capture

The runtime captures the increments of the primary database while the stream of
the segments has a baseline. A runtime that starts without one captures
nothing: the primary database is on its own and the write-ahead log behaves
like the log of a plain SQLite database. The capture starts when the first
peer that consumes the stream takes its baseline and it never stops afterwards.
A peer that takes full copies of the primary database does not consume the
stream: the capture does not start for it.

The capture is woken by the notifications of the driver and by the periodic
scan. Both are a hint that there is something to capture. The boundary of an
increment is decided by the bytes of the log and not by a notification: a
notification that is merged or lost costs a round, it never costs an
increment. The periodic scan finds the increments that the notifications did
not report.

A capture round runs in a fixed order:

1. The driver is scanned. The scan hands out the transactions that were
   committed since the last round.
2. Every transaction is appended to the spool. A segment that is full is
   closed and the transaction is written into the next one.
3. The segment is closed.
4. The barrier of the spool runs when it is due.
5. The durable acknowledgement of the spool is read and it is handed to the
   driver as the capture acknowledgement.

The spool hands out the sequence numbers. The sequence number of the driver
is not used: it does not survive a restart.

### The baseline and the capture

The stream of the segments needs a baseline: the state of the primary database
that the peers start from. The baseline is a file of the primary database and
a boundary on the stream. The runtime does not produce the file before a peer
asks for it.

A peer that takes full copies of the primary database does not take a
baseline: its copy is the database as it is now and not the anchor of the
stream.

A runtime that opens a stream that is not alive resets it: the segments are
gone, the epoch is raised and the capture is closed. The decision is made
from the state of the spool: the acknowledgements of the peers and the durable
acknowledgement of the spool are on the disk, a restart does not forget that
the runtime had a peer.

A runtime that does not capture does not scan the driver, it does not write
the segments of the spool and it does not hand a capture acknowledgement to
the driver. The driver writes the frames of the log back on its own: the log
of the primary database stays as small as the log of a database that nobody
watches.

The capture starts when a peer that consumes the stream takes its baseline:

1. The capture is suspended and the round that is running ends.
2. The driver takes the anchor of the chain. It moves the capture cursor of
   the driver to the boundary of the anchor and it opens the capture.
3. The stream is drained to the boundary of the anchor: the transactions that
   were committed after the stream ended enter it.
4. The capture continues after the boundary.
5. The runtime reports that the peers do not need a new baseline any more.

The anchor opens the capture of the driver while the read mark of the anchor
is held: the frames that were committed after the boundary stay in the log
until the capture took them and the chain of the peers is not broken. The
checksum of the manifest and the integrity check of the anchor read the file
of the anchor alone: they run after the read mark is given back.

The epoch of the stream is raised when the stream is reset. A peer that holds
the baseline of the old stream gets a resync and takes a new one.

The stream holds one baseline: the peers that ask for one share the file of
it. The file is removed when the last peer that reads it is done.

The source serves a snapshot over lanes: the peer opens `SnapshotLanes`
connections and every lane reads the range of its lane from one transfer of
the peer. The source calls `SnapshotProvider.Snapshot` once for a peer and
reads the ranges of its lanes at their offsets; the reader of the provider
implements `io.ReaderAt`. The sessions are keyed by the peer and the lane, and
the runtime aggregates the lanes of a peer as one peer: the collection holds
the threshold at the highest baseline of the lanes, the isolation counts the
bytes of all lanes together as the progress of the peer and the protection
ends every lane of the peer when the stream moved on or the segments it needs
are gone. A transfer without a lane on the line is kept for ten minutes and
its reader is closed when the window is over. A spool that cannot read its
oldest sequence number skips the gap check of the snapshot sessions in the
round, and the handshake of a peer answers with an error instead of a
resync.

### The two lanes of the producer

The producer of the snapshots has two lanes. The anchor lane produces the
baseline of the chain and the copy lane produces a copy of the primary
database for a peer of the full mode.

The mode of the peer travels in the context of the request: a peer that
consumes the stream takes the anchor, a peer that only wants a copy of the
database takes the copy. The copy lane does not wait for the anchor lane, it
does not suspend the capture, it does not drain the chain and it does not
move the capture cursor of the driver. Only the anchor lane opens the capture
and forgets that the peers need a new baseline.

The peers that ask for an anchor while one is produced join it: the anchor is
written once and the peers share the file of it. Two peers that ask for a copy
at the same time share the file of the copy.

`Stats` reports whether the runtime captures.

### The spool that is full

A spool that reached its limit refuses the transactions that do not fit into
it. The runtime keeps them: they are written into the spool as soon as it
has room again. While the spool is full the runtime does not scan the
driver, so that the backlog does not grow in the memory of the runtime, and
it does not hand a capture acknowledgement to the driver, so that the frames
of the log stay in the log.

A transaction that is bigger than the whole spool is refused in another way:
it does not fit into the spool, not even when the spool is empty, so the
room the peers give back does not help. The runtime gives the stream of the
segments up when the spool refuses a transaction this way, see
[the stream that is given up](#the-stream-that-is-given-up).

The write-ahead log of the primary database has a limit of its own: the
driver reclaims the log over it while the runtime holds the frames of the log.
The reclaim waits for the capture acknowledgement of the runtime and gives up
when the acknowledgement does not come in time. The frames the runtime did not
acknowledge stay in the log and the log grows.

The frames of the log stay in the log while the spool is full and the log
grows. The runtime gives the stream of the segments up when the log holds
more bytes that are not in the spool yet than the spool may hold, see
[the stream that is given up](#the-stream-that-is-given-up). The budget of
that decision is the limit of the spool: the log may not hold more bytes
outside of the spool than the spool may hold.

The capacity and the age of the backlog are reported by the statistics of the
runtime.

### The capture that stands still

The producer of the snapshots suspends the capture while it takes the anchor
of the chain: the anchor and the drain that follows it have to see the same
transactions. `Suspend` waits for the round that is running to end and it
keeps the capture from starting a new one until the returned function is
called. The copy lane does not suspend the capture.

## The pause of the peers

The runtime pauses the relay to every peer on the command of the operator.
The peers that connect are refused and the reason of the refusal is part of
the answer of the handshake: the peer sees that the source is paused and not
broken.

The pause is a hard pause. The runtime

1. refuses the peers that connect and it produces no baseline,
2. suspends the capture and closes it,
3. resets the stream of the segments: the epoch is raised, the segments are
   gone and the acknowledgements of the peers are of no use any more.

The primary database works as if it had no peer: the driver does not wait for
a capture acknowledgement and it writes the frames of the write-ahead log back
on its own. The log of the primary database stays as small as the log of a
database that nobody watches.

The peers that are on the line see the epoch of the stream move and their
session ends with a resync. They connect again and they are refused while the
runtime is paused. The runtime does not kick them: it does not have to.

`ResumePeers` lets the peers connect again. The capture stays closed until a
peer that consumes the stream takes the anchor of the chain: the anchor opens
the capture and the increments that follow it reach the peers. The peers come
back on their own, they take the anchor and they receive the stream again.

A pause that could not break the stream holds: the peers stay refused and the
runtime reports the failure. The stream of the segments is intact then and
the peers that are on the line keep receiving it. The pause may be tried
again.

The pause does not survive a restart of the application. The runtime comes up
without a baseline and the peers take one: the relay is running again.

`Stats.Paused` reports that the runtime is paused.

## The acknowledgements

A relay has two acknowledgements and they never stand for each other.

The **capture acknowledgement** says that the increments are in the local
spool. It is handed to the driver as soon as the increments crossed the
persistence barrier of the spool. It does not wait for the peers: the
driver may write the frames of the log back into the primary database and the
WAL does not grow while the peers are away. The frames of the log are only
reused after the acknowledgement: a committed transaction is in the spool or
it is already in the primary database, never in neither of them.

The **peer acknowledgement** says that the increments up to its sequence
number are durable on the peer and that the sequence number is persisted:
the peer applied them to its database or holds them in the staging log of a
baseline that is still being verified. The source reads the same field in
both cases. Every peer has an acknowledgement of its own.
The runtime polls the protocol for them, writes them into the spool and
collects the segments they all cover. The acknowledgements are written before
the segments are removed: a segment that is removed may not be sent again.

The segments are collected up to the threshold of the collection: the lowest
sequence number the peers acknowledged. A peer that is behind holds the
threshold back and the segments it did not apply stay on the disk. When the
spool holds more bytes than `WarnBytes`, the runtime lets the peer that is the
most behind go: it does not hold the threshold back any more and the segments
it did not apply are collected. The peer does not lose anything, it finds the
gap when it comes back and it takes a new snapshot. When every peer is gone,
the end of the stream is the threshold: the stream is of no use to the peers and
the space is free again. The same holds for a runtime with a single peer that
does not apply the stream: the stream is of no use to it.

A runtime that has no baseline waits for a peer: it captures nothing and the
segments of the spool stay empty. A peer that connects later has no stream to
catch up with: it asks for a baseline and the source sends it.

## The restart

The segments of the spool are the truth, the state file of the spool is an
accelerator. The runtime does not keep a cursor in its memory: it reads the
durable acknowledgement of the spool when it starts and it continues from
that position.

The driver hands out the increments of the whole generation of the log again
after a restart. The runtime skips the increments that the spool holds
already: an increment of the same generation that was committed at or before
the position of the durable acknowledgement is in the spool. An increment of
another generation is new data.

The frames that the log held before the driver started belong to the
consumer: it holds the increments it has seen already. The driver does not
report them as lost when the log is reset, the consumer would ask for a new
snapshot for increments it holds already.

The segments that were not published when the runtime died are discarded with
the temporary directory of the spool. Their transactions are captured again
from the log.

## The restart and the continuity

The stream of the segments has to cover the primary database: a transaction
that the stream does not hold is a transaction the peers do not get. The
write-ahead log is reset when the last connection of the primary database
closes. A reset starts a new generation of the log: the frame numbers start
over and the transactions that the stream does not hold are gone.

The runtime decides once whether the stream survived the reset. The decision
waits for the generation of the log: a log that does not exist yet has none.

- The durable acknowledgement of the spool is zero: the stream is empty, the
  runtime starts a new stream.
- The change counter of the primary database is smaller than the change
  counter of the end of the stream: the primary database is behind the stream,
  it lost transactions that the stream holds. The runtime resets the stream, it
  closes the capture and it tells the peers that they need a new baseline.
- The generation of the durable acknowledgement is the generation of the log
  and the log holds the frames of the stream: the log was not reset, the
  runtime continues where the stream ended.
- The generation of the durable acknowledgement is the generation of the log
  and the log holds fewer frames than the stream: the tail of the stream is gone,
  the primary database lost the transactions of the stream. The runtime resets
  the stream.
- The generation of the log is another one and the marker of the last clean
  close describes the end of the stream: the log was reset after the runtime
  closed, the stream was complete then and the reset lost nothing. The stream
  continues across the generation.
- The generation of the log is another one and the stream was captured by this
  run of the runtime: the log was reset while the runtime was running. The log
  is only reset when every frame of it is in the spool, so the reset lost
  nothing. The stream continues across the generation.
- The generation of the log is another one and the marker describes another
  stream or there is none: the stream may have a hole. The runtime resets the
  stream, it closes the capture and it tells the peers that they need a new
  baseline.

The marker is the file `<root of the spool>/<database id>/peer.json`. It
holds the sequence number and the position of the end of the stream. The
runtime writes it when it closes and the stream ends where the capture cursor
of the driver ends: the stream covers the primary database then. A stream that
ends somewhere else may have a hole and no marker is written. The marker is
removed when the stream is reset and when the stream is not complete when the
runtime closes. The runtime reports a stream that is not complete in its
statistics.

The order of the shutdown decides whether the stream survives the restart:

1. The business stops writing to the primary database.
2. The runtime is closed. It writes the transactions that are still pending
   into the spool, it captures the transactions that were committed after the
   last round, it publishes the segments and it writes the marker.
3. The driver is closed. The application closes it, the runtime does not.

## The stream that breaks

The stream is not continuous any more when the log was reset while the driver
had not captured all of its frames. The driver reports that a new snapshot is
needed and the runtime repairs the stream:

1. The spool is reset. The segments are gone, the epoch is raised and the
   sequence numbers start over.
2. The capture is closed. The driver forgets its capture cursor and it writes
   the frames of the log back on its own.
3. The runtime reports that the peers need a new baseline.

The file of the baseline is not written here: the peers ask for a baseline
when they connect and the file is written then. The capture continues after
the boundary of the baseline that the peer takes.

The session of a peer ends with the reset: the segments of the old stream
are gone and the sequence numbers of the new stream start over, a session that
waited for the segments of the old stream would wait for ever. The peer
connects again, the source tells it that a new baseline is needed and the
peer asks for a snapshot in the hello of its next connection. The source
produces one and the peer installs it over the old database.

The log may also be reset while the driver captured all of its frames: the
stream survives the reset and ends in the generation that is gone. The
transactions of the new generation are appended to the stream when a peer asks
for a baseline: the stream covers the database again and the baseline of the
snapshot is the end of the stream.

The acknowledgement of a peer belongs to the stream it was given in. The
source does not report the sequence number of a stream that was reset: it
would collect the segments of the new stream before the peers applied them.

A log that was reset while the runtime was down breaks the stream as well: the
runtime judges the stream when it starts, see
[the restart and the continuity](#the-restart-and-the-continuity).

### The stream that is given up

The runtime gives the stream of the segments up when the write-ahead log of
the primary database holds more bytes that are not in the spool yet than the
spool may hold. The measure is the frames the runtime did not acknowledge:
the frames that are in the log and not in the spool. The size of the file of
the log is not the measure: it is the high water mark of the log and it does
not shrink when the frames are written back.

The capture stands still when the spool is full: the runtime does not hand a
capture acknowledgement to the driver and the frames of the log stay in the
log. A peer that went away holds the segments of the spool back and the log
of the primary database grows without bound. The runtime writes the log back
into the primary database and starts a new stream:

1. The driver writes the whole log back into the database file and shrinks
   the log. The driver forgets the acknowledged position, the capture
   continues in the new generation of the log.
2. The spool is reset. The segments are gone, the epoch is raised and the
   sequence numbers start over.
3. The capture is closed. The stream that follows needs a baseline.
4. The runtime reports that the peers need a new baseline.

The log is written back before the epoch is raised: the frames that were in
the log are in the database file and in the baseline that the peers take
later.

The runtime moves the capture before it gives the stream up: the
transactions that wait for the spool are written into it when it has room
again and the log gives the space back by itself. A spool that holds nothing
that is durable and a capture that moves has no stream to give up: the epoch
is not raised for an empty stream. A capture that stands still is another
case: the frames of the log that the spool does not take are of no use to
anybody, the runtime writes the log back and the space of the log is free
again.

The runtime gives the stream up as well when a transaction does not fit into
the spool. The transaction is dropped with the stream: it never fits into the
spool, so the runtime does not try it again.

The peers need a new baseline when the stream is given up. The stream is shared
by all of them and the epoch is raised, so every peer asks for a baseline of
the primary database again. A peer that is on the line when the stream is given
up sees its session end and connects again.

The limit of the spool bounds the volume the disks may hold: it holds the
increments the peers did not acknowledge and it is the budget of the frames
the capture did not acknowledge. The limit of the log is the brake of the
driver: it gives the space of the log back when nobody consumes it. The limit
of the spool has to be the bigger one: the log lives on the disk of the
business and the spool on the disk of the relay. The looser the limit, the
rarer the stream is given up and the longer the peers wait for their
baseline.

## Persistence and the fault models

The stream of the segments lives in the spool. The segments are the truth of
the stream: the state file of the spool is an accelerator and the marker of
the clean close is a record of the past. The runtime judges the stream once,
when it starts, and it repairs the stream when the judge finds that the stream
does not cover the primary database.

Four faults reach the relay. They lose different things and they are covered
by different layers.

| Fault | What is lost | What covers it |
|---|---|---|
| The process of the source is killed | nothing: the kernel keeps the pages of the log and of the segments | the stream continues: the log keeps its generation and the segments of the spool are the truth |
| The operating system crashes | the pages of the log and of the segments that the kernel did not write back | the barrier of the spool: the durable acknowledgement only names the segments that passed it |
| The machine loses power | the same as the operating system crashes and the pages of the log that SQLite did not sync | the barrier of the spool, the synchronous pragma of the primary database and the judge of the stream |
| The disk is damaged | the pages that the damage reached | the checksum of the segments and the judge of the stream: the stream is rebuilt |

The end-to-end tests kill the process of the primary. The tests of the source
package inject the other faults into the files: they truncate the write-ahead
log of the primary database, they remove it, they write garbage into it and
they make the directory of the spool read-only.

### The change counter

The change counter is a field of the file format of SQLite: it sits at offset
24 of the first page of the database. The pager writes the new counter into
the page 1 image of a transaction that writes page 1.

The counter counts the writes of page 1 and not the transactions: the page 1
images of one generation of the log carry the same counter, because the pager
writes the counter of the database file plus one. The counter moves when the
database file holds a newer page 1.

The counter of the end of the stream and the counter of the primary database
count the same writes of page 1: the primary database is behind the stream when
its counter is the smaller one. The counter does not depend on the generation
of the log, so it also finds the transactions that the primary database lost
when the log was reset.

The transactions of the stream that do not write page 1 do not move the
counter: the position of the stream in the log tells in that case whether the
log still holds the transactions of the stream.

The counter is 32 bits wide and it wraps around. A counter that wrapped is
smaller than the counter it follows: the decision rebuilds the stream once more
than it has to. The direction is the safe one, a stream that is rebuilt too
often costs a snapshot and a stream that is not rebuilt when it has to be costs
the data of the primary database. The decision misses a loss that does not
span a write of page 1: the position of the stream in the log covers the
losses within one generation of the log.

## The statistics

`Stats` reports the state of the runtime:

| Field | Meaning |
|---|---|
| `Driver` | the state of the driver: the generation of the log, the capture cursor, the acknowledged position, the bytes of the log that the consumer did not acknowledge, the checkpoint and the reclaim |
| `Spool` | the state of the spool: the segments, the bytes, the durable sequence, the acknowledged sequence, the age of the backlog and the warnings |
| `Pending` | the work the spool holds: the segments that are not published yet, the bytes of the closed segments, the bytes of the segment that is open, the age of the oldest one and whether the thresholds say that the spool should sync |
| `CapturedSeq` | the highest sequence number that is durable in the spool |
| `PeerSeq` | the threshold of the collection: the segments up to this sequence number may be collected |
| `LagSeq` | the number of the sequence numbers above the threshold of the collection |
| `Lag` | the time since the last acknowledgement of the peer that is the most behind among the peers that hold the threshold back |
| `LastAck` | the time of the last acknowledgement of the peer that is the most behind among the peers that hold the threshold back |
| `Peers` | the state of every peer: the mode it joined in, the sequence number it confirmed, the time of its last acknowledgement, whether it is on the line, whether it was released and the volume of the segments it did not apply |
| `Connected` | at least one peer is on the line |
| `Sessions` | the number of the sessions the source accepted since it started; every lane of a snapshot download is a session |
| `Resyncs` | the number of the resyncs the source asked the peers for since it started |
| `SpoolFull` | the spool reached its limit and the capture stands still |
| `TxTooLargeBytes` | the size of the transaction that did not fit into the spool, the stream was given up because of it |
| `Capturing` | the runtime captures the increments of the primary database |
| `Paused` | the relay to the peers is paused by the operator |
| `SnapshotRequired` | the stream is broken and the peers need a new baseline |
| `SnapshotReason` | why the stream is broken |
| `Abandons` | the number of the streams the runtime gave up |
| `LastError` | the failure of the runtime that is not over yet |
| `LastErrorAt` | when the last failure of the runtime happened |

Every entry of `Peers` is a `PeerStat`. `PeerStat.Mode` tells the mode the
peer joined in: `incremental` for a peer that applies the stream and `full`
for a peer that takes full copies of the primary database. A full peer does
not consume the stream: its sequence number says nothing about the increments
and it does not hold the threshold of the collection back.
`PeerStat.Connected` tells that the peer is on the line: it has a session
that ran the handshake. A peer that went away keeps its entry and the
acknowledgement it sent last, and the lag of the peer keeps growing while it
is gone. `PeerStat.SnapshotBytes`, `PeerStat.SnapshotTotal`,
`PeerStat.SnapshotLanes`, `PeerStat.SnapshotRate` and `PeerStat.SnapshotETA`
report the snapshot download of the peer while it is active: the bytes on the
disk of the peer, the size of the snapshot, the number of the lanes, the rate
and the estimated time.

Every peer of `Peers` holds the volume it did not collect yet: `UnackedSegments`
counts the published segments whose last sequence number is above the sequence
number the peer applied, `UnackedBytes` holds their bytes and `UnackedAge` the
age of the oldest one. The number of the events the peer did not apply
(`LagSeq`) does not depend on the segments: it stays exact when the segments
are collected.

The volume of a peer that was released is a lower bound: the segments it
missed may have been collected already, it does not hold the threshold of the
collection back any more.

## Benchmarks

### Method

The benchmarks of the relay live in the `e2e` package and in the `spool`
package. The ones of the `e2e` package carry the build tag `e2e`: they start
the two sides of a relay in their own processes and they talk over a real TCP
connection. The target `make bench` runs them, one package after the other:

```
SQLITE_RELAY_E2E_ROOT=$PWD/.e2e-root go test -bench . -benchmem -run '^$' -tags e2e -p 1 ./e2e/ ./spool/
```

The three configurations are the primary database alone, the primary database
with the source runtime and the primary database with the source runtime and
a backup that applies the increments of the stream.

| Benchmark | Load | Configuration |
|---|---|---|
| `BenchmarkTheRelayUnderLoad` | one transaction per iteration | the three configurations |
| `BenchmarkTheCommitLatencyOfTheRelay` | one transaction per iteration | the three configurations |
| `BenchmarkTheStatementThroughputOfTheRelay` | one transaction per iteration: an insert, an update, a delete and a transaction of a hundred rows | the three configurations |
| `BenchmarkTheTransferOfTheSegments` | a backlog of 2000 transactions | relay with a backup |
| `BenchmarkTheApplyOfTheSegments` | the same backlog | relay with a backup |
| `BenchmarkTheCatchUpAfterADisconnect` | the same backlog, the backup is killed while it piles up | relay with a backup |
| `BenchmarkTheResourcesDuringTheBackupPause` | 50 transactions per second for four seconds | relay with a backup, the backup is paused |
| `BenchmarkTheSpoolSyncs` | transactions of 64 kilobytes | the three modes of the spool |

Measured on Linux/amd64 with an Intel Core i7-3537U CPU at 2.00 GHz, Go
1.27.0 and SQLite 3.54.1. The work directories of the benchmarks are in the
checkout, on the file system of the machine: the numbers of the transfer and
of the apply are the numbers of the syncs of that file system. The numbers of
one run are in the tables below: they depend on the machine and on the load of
the machine.

### The commit latency

The latency of the commits of the business. The benchmark commits one
transaction per iteration into a table with two columns.

| Configuration | mean (ns) | p50 (ns) | p95 (ns) | p99 (ns) |
|---|---|---|---|---|
| `no-relay` | 33291 | 30523 | 43127 | 54826 |
| `relay-without-backup` | 49495 | 43255 | 62781 | 118598 |
| `relay-with-backup` | 57902 | 44979 | 67809 | 262846 |

The source runtime costs thirteen microseconds on the median of the commits:
the WAL hook of the driver hands the notification to the capture and it
returns. The business does not wait for the capture, for the spool or for the
network.

The backup adds two microseconds to the median and it moves the tail of the
distribution: the ninety-ninth percentile of the commits with a backup is
six times their median. The backup applies the increments of the stream in
the same process and the pages it writes compete with the writes of the
business for the disk.

### The throughput of the statements

The number of the transactions per second of every statement of the business.
Every iteration is one transaction.

| Statement | `no-relay` | `relay-without-backup` | `relay-with-backup` |
|---|---|---|---|
| insert | 31001 | 19912 | 14558 |
| update | 28628 | 18337 | 15444 |
| delete | 13301 | 10089 | 8486 |
| a transaction of a hundred rows | 823 | 712 | 646 |

A transaction of a hundred rows takes 1.2 milliseconds: it costs thirty-eight
times a transaction of one row and it writes two and a half times as many
rows per second. The source runtime costs fifty-six percent of the time of a
transaction of one row and sixteen percent of the time of a transaction of a
hundred rows: the commit of a big transaction writes a hundred times more
pages and the capture of the source reads them all.

### The transfer of the segments

The source pushes the segments of the stream to the backup over TCP. The
backup is paused while the primary writes the backlog of 2000 transactions,
the source keeps the increments in its spool and it pushes them as fast as it
can after the resume.

| Metric | Value |
|---|---|
| bandwidth of the stream | 145312 B/s |
| average size of a segment | 22877 B |
| segments of the backlog | 366 |

The bandwidth is the number of the bytes of the stream per second, from the
resume until the backup holds every increment. The segments are small: a
capture round closes a segment and a segment holds the transactions of one
round.

The source publishes a segment and the backup makes the transactions of a
segment durable before it acknowledges them: the bandwidth of the stream is
the bandwidth of the syncs of the file system of the machine.

### The apply of the segments

The backup applies the increments of the stream one by one. The load is the
same backlog of 2000 transactions.

| Metric | Value |
|---|---|
| transactions applied per second | 42 |
| time to apply the backlog | 47.89 s |

The applier syncs the database of the backup and the state of the backup at
the boundary of every segment: the rate of the apply is the rate of the
syncs of the file system of the machine.

### The catch-up after a disconnect

The backup is killed and the primary writes the backlog of 2000 transactions
while it is away. The backup comes back and the measurement starts when the
backup is started again and ends when it holds every increment.

| Metric | Value |
|---|---|
| time of the catch-up | 47.94 s |
| transactions applied per second | 42 |
| bandwidth of the stream | 174594 B/s |

### The resources during the pause of the backup

The backup is paused and the source keeps working: it captures the increments
of the primary database and it writes them into its spool. The primary writes
50 transactions per second for four seconds. The numbers are the resources of
the process of the primary over the window of the pause.

| Metric | Value |
|---|---|
| time of the CPU | 203 ms |
| peak of the memory | 15104 kB |
| blocks read | 0 |
| blocks written | 5056 |
| time of the window | 4.193 s |

The source of a relay with a paused backup spends the CPU of the commit of
the business and of the capture: it writes the increments into its spool and
it does not push anything. The blocks it writes are the pages of the
transactions and the segments of the spool.

### The syncs of the spool

The number of the fsyncs the spool runs per megabyte it writes. The
transaction of the benchmark holds 64 kilobytes.

| Mode | fsyncs per MiB |
|---|---|
| `OFF` | 0 |
| `NORMAL` | 17.33 |
| `FULL` | 63.49 |

The barrier of `OFF` is the write of the operating system and it costs
nothing. The barrier of `NORMAL` is a batch of 32 segments: the segments of
the batch are synced one by one, the directory of the segments and the state
of the capture are synced once. The barrier of `FULL` syncs the segment, the
directory of the segments and the state of the capture on every transaction,
and it costs nearly four times as much as the barrier of `NORMAL`.

### The cost of the relay on the commit path

The benchmark commits one transaction per iteration into a table with two
columns.

| Configuration | ns/op | WAL bytes | WAL frames |
|---|---|---|---|
| `no-relay` | 31893 | 156733072 | 38042 |
| `relay-without-backup` | 49844 | 75676192 | 174 |
| `relay-with-backup` | 62763 | 68495032 | 307 |

The write-ahead log of the primary database grows with the number of the
commits in every configuration: SQLite does not shrink the log, it writes
the frames back into the database file and reuses the space of the log. The
source runtime keeps the content of the log smaller: it acknowledges the
frames it captured, the driver writes them back and the log starts over.

## The example

The directory `examples/relay` holds a program that shows how an application
uses the relay. It opens a primary database, it attaches the source runtime
to it, it connects a backup to the runtime, it writes rows, it waits for the
backup to catch up, it pauses the backup, it reads the database of the backup
while it is paused, it resumes the backup and it waits for the backup to catch
up again.

```
go run ./examples/relay
```

The business reads the database of the backup only while the backup is
paused: the relay writes the file of the backup itself while the backup is in
sync.

The program works in a temporary directory and removes it when it ends. The
flag `-dir` names a work directory that is kept and that has to be empty, the
flag `-addr` names the address the primary listens on.

```
go run ./examples/relay -dir /tmp/relay
```

The two sides of the relay run in one program in the example. A deployment
runs the primary side with the application and the backup side on another
machine: the example is the configuration of the primary side with the backup
side next to it. The example prints the number of the rows of the primary
database and of the database of the backup after every step.

## Not supported

### A primary database that is written by somebody else

The driver is the only component that may checkpoint the primary database. A
connection that checkpoints it behind the back of the driver makes the driver
fatal: the captured increments cannot be trusted any more.

### Writing to the primary database while the runtime is closed

The stream of the segments has to cover the primary database when the runtime
closes. A transaction that is committed after the runtime closed is not in
the stream and the write-ahead log that holds it is reset when the driver
closes. The runtime cannot see it: the peers need a new baseline.

### An encrypted connection

The protocol does not support an encrypted connection. The application wraps
the listener when it needs one.
