# Protocol

The protocol carries the segments of a spool to a peer. The peer dials the
source, both sides prove that they share the token of the deployment and the
source pushes the segments in the order of their sequence numbers. The peer
applies the transactions of a segment one by one and acknowledges the
sequence number it applied. A connection that breaks is resumed at the
sequence number the peer applied and persisted, so that no segment is lost
and no segment is applied twice.

The source serves every peer that connects. The peers are independent: each
of them resumes at the sequence number it applied and each of them
acknowledges on its own.

The protocol does not apply anything itself and it does not write to the
primary database. The peer side of the protocol receives the segments and
hands the transactions of them to the sink that applies them, the source
side receives the segments of a spool and pushes them.

A peer that has no baseline asks for a snapshot in the hello of its
connection. The source produces one and sends it, the peer installs it and
the increments of the stream that follow the baseline of the snapshot bring
the peer up to date.

The transport is TCP. There is no TLS: the deployment is an internal network
and the shared token is the secret that both sides prove themselves with.

## The frame

Every message of the protocol travels in a frame:

```text
offset  size  field
0       4     magic "SQRL"
4       1     version
5       1     type
6       2     flags (0)
8       4     length (the size of the payload)
12      ...   payload
```

Every field is big endian, like the fields of a segment. The magic tells the
two sides that they speak the same protocol, the version names the format of
the frame and the length names the size of the payload. The flags are
reserved, they are zero and the receiver ignores them.

A frame whose magic is not `SQRL`, whose version is not the version of the
package or whose payload is bigger than 64MB is not a frame of the protocol.
The peer that reads it answers with an error and closes the connection.

The frame carries no checksum. TCP keeps the bytes of the stream intact and
a segment carries the checksums of its header, of its payload and of its
trailer.

## The messages

| Type | Direction | Payload |
|---|---|---|
| `HELLO` | Peer→Source | protocolVersion u32, databaseID 16B, streamID u64, epoch u64, needsSnapshot u8, mode u8, peerID (u16 length + bytes, at most 64), appliedSeq u64, lane u8, lanes u8, snapshotOffset u64, snapshotEpoch u64, snapshotBaselineSeq u64, snapshotBytes u64, snapshotChecksum 32B, nonce 32B, mac 32B |
| `HELLO_ACK` | Source→Peer | protocolVersion u32, epoch u64, resumeSeq u64, nonce 32B, mac 32B |
| `BATCH` | Source→Peer | the segments, each of them with a u32 length that is not zero |
| `SNAPSHOT_META` | Source→Peer | formatVersion u32, databaseID 16B, streamID u64, epoch u64, baselineSeq u64, pageSize u32, bytes u64, checksum 32B |
| `SNAPSHOT_DATA` | Source→Peer | offset u64, the bytes of a part of the file of the snapshot |
| `ACK` | Peer→Source | appliedSeq u64, epoch u64 |
| `HEARTBEAT` | both | unixMillis u64 |
| `FLOW_CONTROL` | Peer→Source | maxUnackedBytes u64 |
| `PAUSE` | Peer→Source | appliedSeq u64 |
| `PAUSED` | Source→Peer | lastSentSeq u64 |
| `RESUME` | Peer→Source | appliedSeq u64 |
| `RESYNC_REQUIRED` | both | reason u8, epoch u64, seq u64 |
| `ERROR` | both | code u8, message (u16 length + bytes) |

A batch carries no sequence numbers of its own. The header and the trailer of
a segment name the range of sequence numbers it holds, the epoch it belongs
to and the checksum of its payload, so the receiver learns everything it
needs from the segment itself.

A batch holds at most 64 segments and its payload holds at most 16MB. A
segment that does not fit into a batch is sent in a batch of its own. A
segment that does not fit into a frame is bigger than 64MB: that is a
mistake in the configuration, the source reports it and sends nothing. A
segment is never cut and never split.

## The handshake

The peer dials the source and sends the `HELLO`. It names the protocol
version, the database, the stream, the mode it joins in, the peer and the
sequence number it applied and persisted. The nonce and the message
authentication code prove that the peer knows the token.

The source answers with the `HELLO_ACK`. It names the protocol version, the
epoch of the stream and the sequence number it continues after. Its nonce and
its message authentication code prove that the source knows the token.

The code of the `HELLO` is

```text
HMAC-SHA256(token, "backup-hello" || nonce || the bytes of the HELLO before the code)
```

The label of the challenge is a part of the bytes the code covers: it does not
change with the name of the peer.

and the code of the `HELLO_ACK` is

```text
HMAC-SHA256(token, "source-hello" || the nonce of the HELLO || the nonce of the HELLO_ACK || the bytes of the HELLO_ACK before the code)
```

Both sides compute the code and compare it with the code they received.

The source checks the following, in this order:

1. The protocol version. A version it does not speak is answered with an
   error that carries the code `version`.
2. The message authentication code. A hello that does not match is answered
   with an error that carries the code `authentication`.
3. The mode and the fields of the snapshot. A mode that is not a mode of the
   protocol, a hello without a snapshot that carries snapshot fields, and a
   hello with a snapshot whose lane is not below its lanes or whose lanes is
   zero or above 64 are answered with an error that carries the code
   `protocol`. The fields of the snapshot are covered by the message
   authentication code of the hello: a peer cannot change them without the
   token.
4. The identifier of the peer. A name that may not be used and a peer that
   is not on the list of the peers that may connect are answered with an
   error that carries the code `identity`. The name of a peer is the name of
   the file that holds its acknowledgement: it may not be empty and it may
   not hold a path separator.
5. The identifier of the database and the number of the stream. A hello that
   names another database or another stream is answered with an error that
   carries the code `identity`.
6. The epoch. A hello of another generation of the stream is answered with a
   `RESYNC_REQUIRED` and not with an error, see below.
7. The stream. A peer that needs a sequence number that is older than the
   oldest segment the source can still provide is answered with a
   `RESYNC_REQUIRED`. A source that cannot read the oldest sequence number
   ends the connection with an error that carries the code `protocol`: the
   peer has not met a gap and it connects again.

A check that fails ends the connection. The source does not push a segment to
a peer that did not prove itself.

The epoch and the applied sequence of the peer come from its sink, not from
the configuration of the protocol. The two belong together: they are the two
halves of the position of the peer in the stream.

A hello that asks for a snapshot skips the checks of the epoch and of the
stream: the peer has no stream yet, there is nothing to compare its epoch and
its applied sequence with. The snapshot carries the epoch of the stream it is
bound to and the peer adopts it. A full peer skips the two checks as well:
it does not consume the increments of the stream.

The token is read from its file again for every handshake, so that a token
that was rotated takes effect without a restart. There is no grace period
with two tokens: a connection that is open keeps the token it proved itself
with, a new connection has to use the token that the file holds.

## The mode

The mode of the `HELLO` tells the source what the peer wants:

| Mode | Meaning |
|---|---|
| 0 | incremental: the peer consumes the increments of the stream |
| 1 | full: the peer wants a copy of the primary database |

The mode is covered by the message authentication code of the `HELLO`: a
peer cannot claim a mode that it did not sign.

The version of the protocol is 4: the hello of the peer carries the mode it
joins in and the fields of the snapshot download. The layout of the hello
changed and a peer of the version 3 does not speak this version.

A full peer receives the snapshot of the source and no segment of the stream.
Its acknowledgement does not count: the source does not hold the stream back
for it, and a source that serves full peers alone captures nothing.

The peer in the full mode installs the copy and ends the session. It opens
the connection again after the refresh interval of its configuration and
takes the next copy. The interval is 24 hours by default.

## The push

The source sends the segments of the spool in the order of their sequence
numbers. A batch holds the segments one after the other, the receiver reads
them with the `segment` package.

The peer applies the transactions of a segment one by one and skips the
transactions it applied already. A transaction is applied when the sink
applied it and persisted the applied sequence. The sink is the part that
writes to the database of the peer, the protocol only asks it for the
sequence number it holds.

A sink that makes the applied transactions durable at the boundary of a
segment implements the `Flusher` interface. The protocol calls it before it
acknowledges the segment: the acknowledgement means that the transactions up
to the sequence number it names are durable and that the sequence number is
persisted.

The boundary of a segment and the boundary of the applied sequence do not
line up: a resumed connection may start in the middle of a segment. The
transactions up to the applied sequence are skipped, the rest of the segment
is applied. A segment that was applied already is not applied again, it is
acknowledged again.

The acknowledgement of the peer means that the transactions up to the
sequence number it names are durable on the peer and that the sequence number
is persisted: they are applied to the database of the peer or held in the
local staging log of a baseline that is still being verified. The source
remembers it per peer: `PeerSeqs` holds the sequence number of every peer and
`AppliedSeq` holds the lowest of them. The stream is caught up when the
slowest peer caught up.

## The snapshot

A peer without a baseline asks for a snapshot in the hello of its
connection. The source produces one and serves it over lanes: the peer opens
`SnapshotLanes` connections, eight by default and at most 64, and every lane
asks for a byte range of the file. `lane` is the number of the lane and
`lanes` is the number of the lanes of the download. The range of the lane
`k` of a file of `Bytes` bytes is `[Bytes*k/lanes, Bytes*(k+1)/lanes)`.

The source produces the snapshot once for a peer: the first lane of the peer
calls `SnapshotProvider.Snapshot` and the other lanes wait for the manifest.
The reader of the provider implements `io.ReaderAt` and every lane reads its
range at its offsets. A source that cannot read the snapshot at an offset
answers with an error. The source keeps the reader of the transfer of a peer
for ten minutes after the last lane of the peer ended and closes it when the
window is over. A peer that comes back within the window continues the
download.

`SNAPSHOT_META` names the database, the generation of the stream, the
sequence number of the last transaction the snapshot holds, the size of the
pages, the size of the file and its SHA-256. It is the manifest of the
snapshot: the identity of a partial snapshot is the tuple of its epoch, its
baseline sequence, its size and its checksum. Every lane receives the
manifest before its bytes. A `SNAPSHOT_DATA` message carries the absolute
offset of its part in the file and the bytes of the part, at most four
megabytes at a time and at most `MaxFrameBytes`. There is no length prefix:
the size of the payload is the offset and the part. The offset of a part is
the end of the previous part of the lane and a lane ends when its range is
complete.

The hello of a lane names the partial snapshot the peer holds:
`snapshotBytes` is the size of the partial file, zero when the peer starts
from the beginning, and `snapshotOffset` is the offset of the lane. The
offset has to lie in the range of the lane, otherwise the source answers
with an error; a lane whose offset is the end of its range receives the
manifest only. `snapshotEpoch`, `snapshotBaselineSeq`, `snapshotBytes`
and `snapshotChecksum` are the identity of the partial snapshot. The source
compares it with the manifest it serves: when the identity does not match it
sends only `SNAPSHOT_META` and ends the lane without data, and the peer
discards the partial snapshot to start over. The lanes of a peer name the
same number of lanes as the transfer; another number is answered with a
protocol error. A hello without a snapshot carries no snapshot field.

The bytes of the snapshot are not bound by the window of the peer. The
window counts the segments of the stream that are in flight, a snapshot is a
file whose lanes read their ranges. The back pressure of the transport is
enough. A transfer holds the segments below its baseline until it is over:
the collection, the isolation and the protection of the primary database
aggregate the lanes of a peer as one peer.

The peer writes the bytes of every lane at their offsets and keeps the
bytes every lane holds. When every range is complete the sink seals the
snapshot: it checks that every lane holds its whole range, that the size
matches the manifest and is a multiple of the page size, it syncs the file
and it records the complete snapshot in the resume record. Sealing does not
read the whole file. A sink that continues a partial snapshot after a restart
returns the identity and the bytes the lanes hold from `ResumeSnapshot`; a
partial snapshot whose identity or lane count does not match does not
continue. The source resumes a lane at the offset of the hello: the bytes the
peer holds are not sent again.

A sink that implements `SnapshotSealer` verifies and installs the snapshot on
its own. The protocol calls `SealSnapshot` after the download instead of
`CommitSnapshot` and ends the snapshot session: the sealed file is complete on
the disk of the peer, `NeedsSnapshot` reports false and the verification does
not depend on the reader the source keeps for the transfer window. The peer
then opens the ordinary session of the stream with the epoch of the manifest
and the baseline sequence as its position. The sink writes the transactions
after the baseline into a local staging log while the sealed file is verified
in the background and acknowledges the highest sequence number that is
durable in it. When the verification passes, the sink promotes the sealed file
to the database and replays the staged transactions into it before it applies
the increments directly. A sink that does not implement `SnapshotSealer`, like
the replica, commits the snapshot in the snapshot session and opens the
ordinary session when the installation is done.

The peer acknowledges the baseline sequence of the manifest. The source
continues with the segments that hold the transactions after the baseline.

The manifest is the link between the snapshot and the stream: the increments
of the stream that follow the baseline bring the database up to date without a
gap and without a repeat. The peer checks the size and the checksum of the
file against the manifest, the source checks the database and the epoch of
the manifest against its own.

A sink that abandons a pending baseline implements `Aborter`: closing the
channel it returns ends the current session with a `RESYNC_REQUIRED` and the
peer asks for a new snapshot on its next connection.

A source that cannot produce a snapshot answers with an error. The peer
does not install anything and the session ends.

The progress of a download is reported on both sides: `Peer.SnapshotProgress`
reports the bytes on the disk of the peer, the total, the lanes, the rate of
a sliding window of ten seconds, the ETA, the bytes it resumed and whether
the last download failed; `Source.SnapshotProgress` reports the same over
the lanes of the peer. The rate and the ETA are zero while no download is
active.

## The resume

There are two ways to continue a stream, they mean the same thing:

- The `HELLO` carries the sequence number the peer applied and persisted.
  The source continues after it.
- The `RESUME` of a connection that is open carries the sequence number the
  peer applied and persisted. The source continues after it and answers
  the `PAUSED` it sent before.

The source sends the segments that hold a transaction after the sequence
number it continues after. A segment that holds transactions before it is
sent again, the peer skips the transactions it applied already.

A lost acknowledgement does not trigger a retransmission. The connection
breaks, the peer reconnects with the sequence number it applied and
persisted and the source sends the segments after it again. The segments that
are sent twice are not applied twice.

The source that cannot provide the sequence number the peer needs sends a
`RESYNC_REQUIRED` and stops. The peer that receives a segment whose first
transaction is after the sequence number it applied sends a `RESYNC_REQUIRED`,
applies nothing and closes the connection. The same happens when the epoch
of a segment is not the epoch of the connection and when a segment does not
hold what it says: the stream of the segments is not continuous any more and
only a new snapshot brings the peer back.

## The flow control

The peer tells the source how many bytes it may have in flight with a
`FLOW_CONTROL`. The limit is absolute: it is the number of bytes the source
sent and that the peer did not acknowledge yet. The source stops sending
when the bytes in flight reach the limit and continues when the peer
acknowledges or when the peer sends a bigger limit.

The source has a limit of its own, 8MB by default. It is the limit that
applies until the peer sends a `FLOW_CONTROL`. A batch never holds more
than the window allows, so the bytes in flight stay below the limit. A
segment that is bigger than the window is sent anyway, it is not cut.

A limit of zero stops the source until the peer sends a bigger limit. A
limit that does not fit into an int is clamped, a peer cannot open the
window of the source by accident.

## The pause

`Pause` asks the source to stop pushing segments. The source keeps the
connection, it stops sending segments and answers with a `PAUSED` that names
the last sequence number it sent. `Pause` waits for that answer and it is
idempotent: a pause that is already running returns without an error.

The peer stops applying the segments as soon as the pause is asked for: the
batches that arrive while the pause runs are skipped and they are not
acknowledged. The source sends them again after the resume.

The answer comes from the side that sends the segments: no segment follows
the `PAUSED`. A caller that pauses before it reads the database of the peer
may rely on that.

The pause survives a broken connection. The peer pauses the source again
as soon as the connection is open, and a pause that is asked for while the
peer is not connected is remembered.

`Resume` tells the source to push again. The source continues after the
sequence number the peer names.

A pause stops the transfer of the segments, it does not stop the capture of
the primary database and it does not touch the spool. The database of the
peer is the part that has to be paused as well, that is not the job of
the protocol.

## The heartbeat and the timeout

Both sides send a `HEARTBEAT` every 5 seconds. A heartbeat is not answered:
the peer sends its own, an answer would only bounce between the two sides. A
connection that stays silent for 30 seconds is closed: the peer is gone or the
network is broken. The idle timeout has to be at least twice the heartbeat
interval, a connection that dies before the first heartbeat is not a
connection.

## The epoch

The epoch names the generation of the stream. It belongs to the durable
applied sequence of the peer: a peer that changes the epoch of its
applied sequence needs a new snapshot, and a peer that keeps the epoch of a
snapshot takes the increments of that stream again.

The peer sends the epoch of its applied sequence in the hello. The epoch
comes from the sink of the peer, the configuration of the protocol does not
hold it: the state of the peer is the only place that knows it. The source
refuses a hello of another generation of the stream with a `RESYNC_REQUIRED`
that names the epoch of the source. `Peer.Epoch` returns that epoch, so
that the caller keeps it together with the applied sequence of the sink.

## The reconnection

The peer opens the connection, because the applied sequence and the pause
live on its side. A connection that breaks is opened again with a delay that
starts at one second, doubles with every attempt and stops at one minute.
The delay carries a jitter of up to half of the delay, so that the peers of
a deployment do not reconnect at the same time. The delay never grows beyond
the maximum. A connection that lived longer than a heartbeat starts the delay
over.

A peer that needs a new snapshot stops: the run ends with
`ErrResyncRequired` and the errors of the package can be matched with
`errors.Is`. The caller asks for a snapshot in the hello of the next
connection and the source sends it.

The source keeps serving after a resync. The peer that needs a new
baseline asks for one in the hello of its next connection, the source sends
it and the peer installs it over the database it had.

## The peers of a source

A source serves every peer that connects to it. The peers of a source are
independent of each other:

- Every peer resumes at the sequence number it applied and persisted. A peer
  that is behind does not hold the other peers back: the source sends it the
  segments that follow its own position.
- Every peer acknowledges on its own. The acknowledgement of a peer names
  the sequence number that peer applied and the epoch of the stream it
  belongs to.
- Every peer has a connection of its own. A peer that does not move does not
  hold the other peers back.

The name of a peer identifies it: it is the name of the file that holds its
acknowledgement and the name the source checks against `AllowedPeers`. A list
that is empty allows every peer that knows the token.

The source collects the segments of its spool when every peer acknowledged
them. The lowest acknowledgement of the peers is the threshold of the
collection, so that a segment that one peer did not apply stays on the disk.
A source that never had a peer collects them anyway: there is no backup to
keep. See [docs/spool.md](spool.md).

## The state of the connection

Both sides tell whether the peer is on the line and how often they met.

| Method | Meaning |
|---|---|
| `Source.Connected` | a peer is on the line |
| `Source.ConnectedPeers` | the names of the peers that are on the line |
| `Source.Sessions` | the number of the sessions the source accepted since it started |
| `Source.Resyncs` | the number of the resyncs the source asked the peers for since it started |
| `Source.PeerSeqs` | the sequence number every peer acknowledged |
| `Source.PeerAcks` | the acknowledgement of every peer with the time of the last one |
| `Source.SnapshotSessions` | the lanes of the snapshots that transfer a snapshot: the peer, the mode, the epoch, the baseline, the lane, the lanes, the size and the bytes the lane transferred |
| `Source.SnapshotProgress` | the progress of the snapshot download of a peer |
| `Source.SessionIDs` | the identities of the sessions of a peer, one per lane |
| `Peer.Connected` | the ordinary session runs or a snapshot download is active |
| `Peer.Attempts` | the number of the connections the peer opened since it started |
| `Peer.CorruptSegments` | the number of the segments that did not hold what they said |
| `Peer.SnapshotProgress` | the progress of the snapshot download of the peer |

A session that failed the handshake is a session as well: the peer was on
the line. Every dial is an attempt, a connection that fails the handshake as
well. Every lane of a snapshot download is a session of its own and counts in
`Sessions`: the sessions are keyed by the peer and the lane.
`ConnectedPeers` names a peer once and `ClosePeer` closes every lane of
the peer.

The counters start over with every run of the process.

## The interfaces

The protocol package defines the interfaces of the two sides. The source side
takes the segments from a `SegmentSource` and the peer side hands the
transactions to a `SegmentSink`:

```go
type SegmentSource interface {
	Epoch() uint64
	OldestSeq() (uint64, error)
	SegmentsAfter(ctx context.Context, seq uint64, limit int64) ([]Segment, error)
}

type SegmentSink interface {
	Apply(ctx context.Context, tx segment.Tx) error
	AppliedSeq(ctx context.Context) (uint64, error)
	Epoch() uint64
}
```

A source that cannot read the lowest sequence number returns an error from
`OldestSeq`; the handshake ends the connection with the code `protocol` and the
source does not judge the gap of a snapshot session in that round.
`SpoolSource` returns the error of the spool.

A sink that makes the applied transactions durable at the boundary of a
segment implements the `Flusher` interface, a sink that takes a snapshot to
establish its baseline implements the `SnapshotSink` interface and the source
that produces the snapshot implements the `SnapshotProvider` interface:

```go
type Flusher interface {
	Flush(ctx context.Context) error
}

type SnapshotSink interface {
	NeedsSnapshot() bool
	ResumeSnapshot() (SnapshotResume, bool)
	BeginSnapshot(ctx context.Context, meta SnapshotMeta, lanes int) (SnapshotWriter, error)
	CommitSnapshot(ctx context.Context) error
	DiscardSnapshot() error
}

type SnapshotResume struct {
	Meta     SnapshotMeta
	Lanes    int
	Received []uint64
}

type SnapshotWriter interface {
	io.WriterAt
	Received() []uint64
}

type SnapshotProvider interface {
	Snapshot(ctx context.Context) (SnapshotMeta, io.ReadCloser, error)
}

type SnapshotProgress struct {
	Active    bool
	Failed    bool
	Received  uint64
	Total     uint64
	Lanes     int
	Rate      float64
	ETA       time.Duration
	StartedAt time.Time
	Resumed   uint64
}
```

A sink that verifies and installs the baseline while the increments of the
stream continue implements `SnapshotSealer` and `Aborter`:

```go
type SnapshotSealer interface {
	SealSnapshot(ctx context.Context) error
}

type Aborter interface {
	Abort() <-chan struct{}
}
```

The reader of a snapshot that `SnapshotProvider` returns implements
`io.ReaderAt`: the source reads the range of every lane at its offset. The
peer calls `DiscardSnapshot` when the identity or the number of the lanes of
the partial snapshot does not match the manifest.

`SpoolSource` in `spool_source.go` is the adapter of the spool. It takes the
segments that the spool published, it never sends a segment that waits for
the barrier of the spool.

The limit of `SegmentsAfter` names the number of bytes the source may send at
the moment. The source asks for the segments it can send, so that a segment
of the spool is read once and not once per batch.

The source accepts the connections:

```go
src, err := protocol.NewSourceWithSnapshot(cfg, protocol.NewSpoolSource(sp), producer)
err = src.Serve(ctx, listener)
```

and the peer dials the source:

```go
p, err := protocol.NewPeer(cfg, sink)
err = p.Run(ctx, "10.0.0.2:9000")
```

`Serve` runs every connection in a goroutine of its own. A peer that does not
move does not hold the other peers back.

## The configuration

| Setting | Default | Meaning |
|---|---|---|
| `TokenFile` | | the file that holds the shared token |
| `DatabaseID` | | the name of the database the segments belong to |
| `StreamID` | | the number of the stream |
| `PeerID` | | the name of the peer, the source checks it against its list. A peer needs one |
| `AllowedPeers` | | the peers that may connect, every peer when the list is empty |
| `HeartbeatInterval` | 5s | the time between two heartbeats |
| `IdleTimeout` | 30s | the time a connection may stay silent |
| `MaxBatchBytes` | 16MB | the size of the payload of a batch |
| `MaxFrameBytes` | 64MB | the size of the payload of a frame |
| `MaxUnackedBytes` | 8MB | the bytes the source may have in flight |
| `BackoffMin` | 1s | the shortest delay between two connection attempts |
| `BackoffMax` | 60s | the longest delay between two connection attempts |
| `Mode` | incremental | the mode the peer joins in, the source ignores it |
| `RefreshInterval` | 24h | the time between two pulls of a full copy |
| `SnapshotLanes` | 8 | the number of the connections the peer uses to download a snapshot, 1 to 64 |
| `OnSnapshotProgress` | | called with the progress of a snapshot download |

## Not supported

### A spool that is broken

A spool whose stream is broken ends the session of every connection: the
segments of the spool cannot be read. The source keeps accepting and the
peer asks for a snapshot when the spool is reset.

### A peer that is behind the source

The source sends a `RESYNC_REQUIRED` when the peer asks for a sequence
number that the source cannot provide any more. The protocol does not take
the snapshot, the peer that owns the snapshot takes it.

### A snapshot that is checked part by part

A partial snapshot continues only when its epoch, its baseline sequence, its
size and its checksum are those of the manifest of the source. The protocol
checks the whole file when the snapshot is installed, not the parts of it.

### A peer of an older protocol version

The protocol version is 4. A peer of the version 3 is refused with the code
`version`: there is no compatibility with the older layout of the hello.

### The data of the segments

The protocol carries the segments as they are. It does not read the pages of
the primary database and it does not write to the database of the peer, the
sink does that.

### A connection that is encrypted

There is no TLS and there is no certificate. The token is the secret of the
deployment.
